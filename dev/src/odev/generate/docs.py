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

import json
import re
import tomllib
from dataclasses import asdict, dataclass
from pathlib import Path

import tomlkit

from .output import Output
from .parser import Config, ConfigType, Service, service_feature

BINDINGS = [
    ("rust", "Rust", "rust"),
    ("java", "Java", "java"),
    ("python", "Python", "python"),
    ("nodejs", "Node.js", "javascript"),
    ("ruby", "Ruby", "ruby"),
    ("go", "Go", "go"),
    ("c", "C", "c"),
    ("cpp", "C++", "cpp"),
]


def generate(out: Output, services: dict[str, Service]):
    support = {name: supported_features(name) for name, _, _ in BINDINGS}
    providers = parse_s3_compatible_providers(Path("rust/services/s3/src/compatible_services.md"))
    result = []
    for name, service in services.items():
        scheme = name.replace("_", "-")
        feature = service_feature(name)
        groups = list(dict.fromkeys(c.group or "General" for c in service.config))
        groups.sort(key=lambda group: group == "Deprecated")
        examples = []
        for binding, _, language in BINDINGS:
            enabled = support[binding]
            if enabled is not None and feature and feature not in enabled:
                continue
            minimal, full = render_examples(binding, scheme, service.config, groups)
            examples.append({"binding": binding, "language": language, "minimal": minimal, "full": full})
        doc = {
            "name": name,
            "scheme": scheme,
            "groups": groups,
            "configs": [config_doc(c) for c in service.config],
            "examples": examples,
        }
        if scheme == "s3":
            doc["providers"] = providers
        result.append(doc)
    bindings = [{"id": name, "label": label, "language": language} for name, label, language in BINDINGS]
    data = {"bindings": bindings, "services": sorted(result, key=lambda d: d["scheme"])}
    out.write(Path("website/data/services.json"), json.dumps(data, indent=2, ensure_ascii=False) + "\n")


def supported_features(binding: str) -> set[str] | None:
    if binding == "rust":
        return None
    path = Path("bindings") / ("c" if binding == "go" else binding) / "Cargo.toml"
    content = path.read_text(encoding="utf-8")
    if binding == "go":
        common = tomllib.loads(content).get("features", {}).get("services-go-common")
        if not isinstance(common, list):
            raise ValueError(f"{path} is missing the services-go-common feature array")
        return {f.removeprefix("opendal/") for f in common if f.startswith("opendal/services-")}
    if binding == "c":
        manifest = tomlkit.parse(content)
        features = manifest.get("features", {})
        for key in list(features):
            if key.startswith("services-go-"):
                del features[key]
        content = tomlkit.dumps(manifest)
    return set(re.findall(r"services-[a-z0-9-]+", re.sub(r"#.*", "", content)))


def parse_s3_compatible_providers(path: Path):
    lines = path.read_text(encoding="utf-8").splitlines()

    def table(heading, columns):
        found = False
        rows = []
        for line in map(str.strip, lines):
            if line == heading:
                found = True
                continue
            if found and line.startswith("### "):
                break
            if not found or not line.startswith("|"):
                continue
            cells = [cell.strip() for cell in line.strip("|").split("|")]
            if len(cells) != 3 or cells[0] == "Provider" or not cells[0].strip("- "):
                continue
            cells[0] = cells[0].strip("`")
            rows.append(dict(zip(columns, cells, strict=True)))
        if not rows:
            raise ValueError(f"no markdown table rows found under {heading}")
        return rows

    return {
        "regional": table("### Regional endpoints", ("provider", "default_host", "addressing")),
        "protocol": table(
            "### Providers with protocol differences", ("provider", "signing_region", "write_verification")
        ),
        "preset_schemes": ["r2", "oci", "supabase"],
    }


FIELD_TYPES = {
    ConfigType.BOOL: ("bool", "true"),
    ConfigType.STRING: ("string", "..."),
    ConfigType.HASH_MAP: ("map", '{"key":"value"}'),
    ConfigType.DURATION: ("duration", "10s"),
    ConfigType.VEC: ("list", "value1,value2"),
}


def config_doc(field: Config):
    kind, _ = FIELD_TYPES.get(field.value, ("integer", "1000"))
    doc = {
        "name": field.name,
        "type": kind,
        "required": not field.optional,
        "group": field.group or "General",
    }
    if field.default_value is not None:
        doc["default"] = field.default_value
    if field.example is not None:
        doc["example"] = field.example
    if field.deprecated:
        doc["deprecated"] = asdict(field.deprecated)
    doc["comments"] = field.comments
    return doc


@dataclass(frozen=True)
class Syntax:
    opening: str
    closing: str
    indent: str
    comment: str
    assignment: str


SYNTAX = {
    "rust": Syntax(
        'use opendal::Operator;\n\nlet operator = Operator::via_iter("{scheme}", [\n',
        "])?;",
        "    ",
        "// ",
        '("{name}".to_string(), {value}.to_string()),',
    ),
    "python": Syntax(
        'import opendal\n\noperator = opendal.Operator(\n    "{scheme}",\n',
        ")",
        "    ",
        "# ",
        "{name}={value},",
    ),
    "nodejs": Syntax(
        'import {{ Operator }} from "opendal";\n\nconst operator = new Operator("{scheme}", {{\n',
        "}});",
        "  ",
        "// ",
        "{name}: {value},",
    ),
    "java": Syntax(
        "import java.util.HashMap;\nimport java.util.Map;\nimport org.apache.opendal.Operator;\n\nMap<String, String> config = new HashMap<>();\n",
        'Operator operator = Operator.of("{scheme}", config);',
        "",
        "// ",
        'config.put("{name}", {value});',
    ),
    "go": Syntax(
        'import opendal "github.com/apache/opendal/bindings/go"\n\noperator, err := opendal.NewOperator("{scheme}", opendal.OperatorOptions{{\n',
        "}})",
        "\t",
        "// ",
        '"{name}": {value},',
    ),
    "c": Syntax(
        '#include "opendal.h"\n\nopendal_operator_options *options = opendal_operator_options_new();\n',
        'opendal_operator *op = NULL;\nopendal_error *error = opendal_operator_new("{scheme}", options, &op);\nopendal_operator_options_free(options);\nif (error != NULL) {{\n    /* ... handle the error ... */\n    opendal_error_free(error);\n}} else {{\n    /* ... use op ... */\n    opendal_operator_free(op);\n}}',
        "",
        "// ",
        'opendal_operator_options_set(options, "{name}", {value});',
    ),
    "cpp": Syntax(
        '#include "opendal.hpp"\n\nstd::unordered_map<std::string, std::string> config{{\n',
        '}};\nopendal::Operator op("{scheme}", config);',
        "    ",
        "// ",
        '{{"{name}", {value}}},',
    ),
    "ruby": Syntax(
        'require "opendal"\n\noperator = OpenDal::Operator.new("{scheme}", {{\n',
        "}})",
        "  ",
        "# ",
        '"{name}" => {value},',
    ),
}


def render_examples(binding: str, scheme: str, configs: list[Config], groups: list[str]):
    syntax = SYNTAX[binding]
    minimal = full = syntax.opening.format(scheme=scheme)
    comment = syntax.indent + syntax.comment
    grouped = {g: [] for g in groups}
    for field in configs:
        if field.deprecated:
            continue
        value = field.default_value if field.default_value is not None else field.example
        if value is None:
            _, value = FIELD_TYPES.get(field.value, ("integer", "1000"))
        literal = '"' + value.replace("\\", "\\\\").replace('"', '\\"') + '"'
        if binding == "ruby":
            literal = literal.replace("#", "\\#")
        assignment = syntax.assignment.format(name=field.name, value=literal)
        active = not field.optional or field.minimal
        if active:
            minimal += syntax.indent + assignment + "\n"
        doc = "".join((comment + line).rstrip() + "\n" for line in field.comments.splitlines())
        grouped[field.group or "General"].append(doc + (syntax.indent if active else comment) + assignment)

    nonempty = [group for group in groups if grouped[group]]
    for group in nonempty:
        if len(nonempty) > 1:
            full += f"{comment}--- {group} ---\n"
        full += "\n\n".join(grouped[group]) + "\n"
    close = syntax.closing.format(scheme=scheme)
    return minimal + close, full + close
