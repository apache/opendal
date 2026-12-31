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

"""Generate the website layer catalog and examples for each supported binding."""

import json
import re
import tomllib
from dataclasses import asdict, replace
from pathlib import Path

from .layer_parser import FACADE, TERMINALS, Config, Layer
from .output import Output

CATEGORIES = [
    {
        "id": "resilience",
        "label": "Resilience & Traffic",
        "slugs": ["retry", "timeout", "concurrent-limit", "throttle", "aimd", "hedge", "tail-cut"],
    },
    {
        "id": "observability",
        "label": "Observability",
        "slugs": [
            "logging",
            "metrics",
            "tracing",
            "otel-metrics",
            "otel-trace",
            "prometheus",
            "prometheus-client",
            "fastmetrics",
            "fastrace",
            "dtrace",
            "await-tree",
            "hotpath",
        ],
    },
    {"id": "caching", "label": "Caching & Routing", "slugs": ["cache", "foyer", "route", "immutable-index"]},
    {
        "id": "data",
        "label": "Data & Compatibility",
        "slugs": ["checksum", "mime-guess", "capability-override", "sanity-check", "chaos"],
    },
]

BINDINGS = {
    "rust": ("Rust", "rust"),
    "java": ("Java", "java"),
    "python": ("Python", "python"),
    "nodejs": ("Node.js", "javascript"),
    "ruby": ("Ruby", "ruby"),
    "go": ("Go", "go"),
    "c": ("C", "c"),
    "cpp": ("C++", "cpp"),
    "dotnet": (".NET", "csharp"),
}

# Only options exposed by each binding's native layer API, in example order.
# canonical key, public name, native type, optional unit
OPTIONS = {
    "java": {
        "cache": [
            ("cache", "cache", "AsyncOperator / Operator", None),
            ("chunk_size", "chunkSize", "long", "bytes"),
            ("ttl", "ttl", "java.time.Duration", None),
        ],
        "capability-override": [("overrides", "overrides", "String", None)],
        "chaos": [("error_ratio", "errorRatio", "double", None)],
        "concurrent-limit": [
            ("permits", "permits", "long", None),
            ("read_permits", "readPermits", "long", None),
            ("write_permits", "writePermits", "long", None),
            ("list_permits", "listPermits", "long", None),
            ("http_permits", "httpPermits", "long", None),
        ],
        "hedge": [
            ("delay", "delay", "java.time.Duration", None),
            ("stat_delay", "statDelay", "java.time.Duration", None),
            ("read_delay", "readDelay", "java.time.Duration", None),
            ("max_hedges", "maxHedges", "int", None),
            ("hedge_stat", "hedgeStat", "boolean", None),
            ("hedge_read", "hedgeRead", "boolean", None),
        ],
        "immutable-index": [("keys", "keys", "String...", None)],
        "logging": [],
        "mime-guess": [],
        "sanity-check": [],
        "retry": [
            ("jitter", "jitter", "boolean", None),
            ("factor", "factor", "float", None),
            ("min_delay", "minDelay", "java.time.Duration", None),
            ("max_delay", "maxDelay", "java.time.Duration", None),
            ("max_times", "maxTimes", "long", None),
        ],
        "route": [("route", "route", "String, AsyncOperator / Operator", None)],
        "tail-cut": [
            ("percentile", "percentile", "int", None),
            ("safety_factor", "safetyFactor", "double", None),
            ("window", "window", "java.time.Duration", None),
            ("min_samples", "minSamples", "int", None),
            ("min_deadline", "minDeadline", "java.time.Duration", None),
            ("max_deadline", "maxDeadline", "java.time.Duration", None),
        ],
        "throttle": [("bandwidth", "bandwidth", "long", "bytes/sec"), ("burst", "burst", "long", "bytes")],
        "timeout": [
            ("timeout", "timeout", "java.time.Duration", None),
            ("io_timeout", "ioTimeout", "java.time.Duration", None),
            ("operation_timeout", "operationTimeout", "Operation, java.time.Duration", None),
        ],
    },
    "python": {
        "capability-override": [("overrides", "overrides", "str", None)],
        "concurrent-limit": [
            ("permits", "limit", "int", None),
            ("read_permits", "read_permits", "int", None),
            ("write_permits", "write_permits", "int", None),
            ("list_permits", "list_permits", "int", None),
        ],
        "mime-guess": [],
        "retry": [
            ("max_times", "max_times", "int", None),
            ("factor", "factor", "float", None),
            ("jitter", "jitter", "bool", None),
            ("min_delay", "min_delay", "float", "seconds"),
            ("max_delay", "max_delay", "float", "seconds"),
        ],
        "timeout": [
            ("timeout", "timeout", "float", "seconds"),
            ("io_timeout", "io_timeout", "float", "seconds"),
        ],
    },
    "nodejs": {
        "capability-override": [("overrides", "overrides", "string", None)],
        "concurrent-limit": [
            ("permits", "permits", "number", None),
            ("http_permits", "httpPermits", "number", None),
        ],
        "logging": [],
        "retry": [
            ("jitter", "jitter", "boolean", None),
            ("max_times", "maxTimes", "number", None),
            ("factor", "factor", "number", None),
            ("min_delay", "minDelay", "number", "ms"),
            ("max_delay", "maxDelay", "number", "ms"),
        ],
        "throttle": [
            ("bandwidth", "bandwidth", "number", "bytes/sec"),
            ("burst", "burst", "number", "bytes"),
        ],
        "timeout": [("timeout", "timeout", "number", "ms"), ("io_timeout", "ioTimeout", "number", "ms")],
    },
    "ruby": {
        "concurrent-limit": [("permits", "permits", "Integer", None)],
        "retry": [],
        "throttle": [
            ("bandwidth", "bandwidth", "Integer", "bytes/sec"),
            ("burst", "burst", "Integer", "bytes"),
        ],
        "timeout": [
            ("timeout", "timeout", "Float", "seconds"),
            ("io_timeout", "io_timeout", "Float", "seconds"),
        ],
    },
    "go": {
        "retry": [
            ("jitter", "RetryJitter()", "RetryOption", None),
            ("factor", "RetryFactor", "float64", None),
            ("min_delay", "RetryMinDelay", "time.Duration", None),
            ("max_delay", "RetryMaxDelay", "time.Duration", None),
            ("max_times", "RetryMaxTimes", "int", None),
        ],
        "timeout": [
            ("timeout", "timeout", "time.Duration", None),
            ("io_timeout", "ioTimeout", "time.Duration", None),
        ],
    },
    "cpp": {
        "retry": [
            ("jitter", "jitter", "bool", None),
            ("factor", "factor", "float", None),
            ("min_delay", "min_delay", "std::chrono::nanoseconds", None),
            ("max_delay", "max_delay", "std::chrono::nanoseconds", None),
            ("max_times", "max_times", "uint64_t", None),
        ],
        "timeout": [
            ("timeout", "timeout", "std::chrono::nanoseconds", None),
            ("io_timeout", "io_timeout", "std::chrono::nanoseconds", None),
        ],
    },
    "dotnet": {
        "capability-override": [("overrides", "Overrides", "string", None)],
        "concurrent-limit": [
            ("permits", "Permits", "nuint", None),
            ("http_permits", "HttpPermits", "nuint?", None),
        ],
        "mime-guess": [],
        "retry": [
            ("jitter", "Jitter", "bool", None),
            ("factor", "Factor", "float", None),
            ("min_delay", "MinDelay", "TimeSpan", None),
            ("max_delay", "MaxDelay", "TimeSpan", None),
            ("max_times", "MaxTimes", "nuint", None),
        ],
        "throttle": [("bandwidth", "Bandwidth", "uint", None), ("burst", "Burst", "uint", None)],
        "timeout": [("timeout", "Timeout", "TimeSpan", None), ("io_timeout", "IoTimeout", "TimeSpan", None)],
    },
}


def generate(out: Output, layers: list[Layer]):
    data = build_output(layers)
    out.write(Path("website/data/layers.json"), json.dumps(data, ensure_ascii=False, indent=2) + "\n")


def present(**fields):
    """Match the catalog's optional keys without dropping false or empty strings."""
    return {key: value for key, value in fields.items() if value is not None}


def build_output(layers: list[Layer]):
    defaults = tomllib.loads(FACADE.read_text(encoding="utf-8"))["features"]["default"]
    enabled = {}
    for binding in BINDINGS:
        if binding == "rust":
            continue
        path = Path("bindings", "c" if binding == "go" else binding, "Cargo.toml")
        dep = tomllib.loads(path.read_text(encoding="utf-8")).get("dependencies", {}).get("opendal", {})
        if isinstance(dep, str):
            dep = {}
        enabled[binding] = set(dep.get("features", []))
        if dep.get("default-features", True):
            enabled[binding].update(defaults)

    docs = []
    for layer in layers:
        examples = []
        for binding, (_, language) in BINDINGS.items():
            if binding not in ("rust", "c") and layer.slug not in OPTIONS[binding]:
                continue
            registered = layer.registry_name and (
                binding == "rust" or layer.feature is None or layer.feature in enabled[binding]
            )
            if binding == "c" and not registered:
                continue
            registry = registry_snippet(binding, layer) if registered else None
            examples.append(render_example(binding, language, layer, registry))

        docs.append(
            present(
                slug=layer.slug,
                name=layer.name,
                feature=layer.feature,
                registry_name=layer.registry_name,
                deprecated=asdict(layer.deprecated) if layer.deprecated else None,
                description=layer.description,
                note=layer.note,
                groups=list(dict.fromkeys(c.group for c in layer.configs)),
                configs=[
                    present(
                        name=c.name,
                        type=c.value_type,
                        required=c.required,
                        group=c.group,
                        default=c.default_value,
                        example=c.example,
                        values=c.values or None,
                        registry_key=c.registry_key,
                        rust_method=c.rust_method,
                        rust_only=c.rust_only,
                        deprecated=asdict(c.deprecated) if c.deprecated else None,
                        comments=c.comments,
                    )
                    for c in layer.configs
                ],
                examples=examples,
            )
        )
    return {
        "bindings": [
            {"id": key, "label": label, "language": lang} for key, (label, lang) in BINDINGS.items()
        ],
        "categories": CATEGORIES,
        "layers": docs,
    }


def integer(n: int):
    return str(n) if n < 10000 else f"{n:_}"


def format_duration(binding: str, value: str) -> str:
    match = re.fullmatch(r"([0-9]+)(ms|s|m)", value)
    if not match:
        return f'"{value}"'
    amount = int(match[1])
    unit = {"ms": "millisecond", "s": "second", "m": "minute"}[match[2]]
    millis = amount * {"ms": 1, "s": 1000, "m": 60000}[match[2]]
    match binding:
        case "rust":
            return (
                f"Duration::from_millis({amount})"
                if unit == "millisecond"
                else f"Duration::from_secs({millis // 1000})"
            )
        case "java":
            method = "Millis" if unit == "millisecond" else unit.title() + "s"
            return f"Duration.of{method}({amount})"
        case "python" | "ruby":
            return str(millis / 1000) if millis % 1000 else str(millis // 1000)
        case "nodejs":
            return integer(millis)
        case "go":
            return f"{amount}*time.{unit.title()}"
        case "cpp":
            return f"std::chrono::{unit}s({amount})"
        case "dotnet":
            return f"TimeSpan.From{unit.title()}s({amount})"
        case _:
            return f'"{value}"'


def sample(field: Config):
    if field.example is not None:
        return field.example
    if field.default_value is not None:
        return field.default_value
    return {
        "bool": "true",
        "integer": "16",
        "float": "1.0",
        "duration": "10s",
        "enum": field.values[0] if field.values else "fast",
        "list<float>": "[0.1, 1.0, 10.0]",
        "list<string>": "path/to/file",
        "operator": "cache",
    }.get(field.value_type, "...")


def literal(binding: str, field: Config):
    value = sample(field)
    match field.value_type:
        case "bool" if binding == "python":
            return str(value == "true")
        case "integer" if binding in ("rust", "java", "nodejs", "ruby", "dotnet") and value.isdecimal():
            return integer(int(value))
        case "float":
            factor = field.name == "factor" and binding in ("java", "dotnet", "cpp")
            if (binding == "rust" or factor) and "." not in value:
                value += ".0"
            return value + ("f" if factor else "")
        case "string" | "enum" | "list<string>":
            return json.dumps(value, ensure_ascii=False) + (
                ".to_string()" if binding == "rust" and field.takes_owned_string else ""
            )
        case "duration":
            return format_duration(binding, value)
        case "list<float>":
            return "vec!" + value
    return value


# Registry snippets all pass strings. Keep optional settings commented out.
REGISTRY = {
    "rust": (
        'use opendal::Operator;\n\nlet op = Operator::via_iter("memory", [',
        "    ",
        "({}.to_string(), {}.to_string()),",
        "])?;",
    ),
    "java": (
        (
            "import java.util.HashMap;\nimport java.util.Map;\nimport org.apache.opendal.Operator;\n\n"
            "Map<String, String> config = new HashMap<>();"
        ),
        "",
        "config.put({}, {});",
        'Operator op = Operator.of("memory", config);',
    ),
    "python": (
        'import opendal\n\nop = opendal.Operator(\n    "memory",\n    **{',
        "        ",
        "{}: {},",
        "    },\n)",
    ),
    "nodejs": (
        'import { Operator } from "opendal";\n\nconst op = new Operator("memory", {',
        "  ",
        "{}: {},",
        "});",
    ),
    "ruby": (
        'require "opendal"\n\nop = OpenDal::Operator.new("memory", {',
        "  ",
        "{} => {},",
        "})",
    ),
    "go": (
        'import opendal "github.com/apache/opendal/bindings/go"\n\nop, err := opendal.NewOperator("memory", opendal.OperatorOptions{',
        "\t",
        "{}: {},",
        "})",
    ),
    "c": (
        '#include "opendal.h"\n\nopendal_operator_options *opts = opendal_operator_options_new();',
        "",
        "opendal_operator_options_set(opts, {}, {});",
        (
            '\nopendal_operator *op = NULL;\nopendal_error *err = opendal_operator_new_with_layers("memory", opts, NULL, &op);\n'
            "opendal_operator_options_free(opts);\nif (err) {\n    opendal_error_free(err);\n    return 1;\n}\n"
            "// Use op here.\nopendal_operator_free(op);"
        ),
    ),
    "cpp": (
        '#include "opendal.hpp"\n\nstd::unordered_map<std::string, std::string> config{',
        "    ",
        "{{{}, {}}},",
        '};\nopendal::Operator op("memory", config);',
    ),
    "dotnet": (
        'using OpenDAL;\n\nusing var op = new Operator("memory", new Dictionary<string, string>\n{',
        "    ",
        "[{}] = {},",
        "});",
    ),
}


def registry_snippet(binding: str, layer: Layer, *, minimal=False):
    start, indent, entry, end = REGISTRY[binding]
    marker = "# " if binding in ("ruby", "python") else "// "
    settings = [("layers", layer.registry_name, True, "")]
    if minimal:
        showcase = {
            "capability-override": {"overrides": "write_with_if_not_exists=false"},
            "concurrent-limit": {"permits": "16"},
            "retry": {"max_times": "3"},
            "timeout": {"timeout": "10s", "io_timeout": "30s"},
        }.get(layer.slug)
        if showcase is None:
            showcase = {f.registry_key: sample(f) for f in layer.configs if f.registry_key and f.required}
        settings.extend((f"layer.{layer.registry_name}.{k}", v, True, "") for k, v in showcase.items())
    else:
        settings.extend(
            (f"layer.{layer.registry_name}.{f.registry_key}", sample(f), f.required, f.summary)
            for f in layer.configs
            if f.registry_key
        )
    lines = [start]
    for key, value, required, doc in settings:
        if doc:
            lines.append(indent + marker + doc)
        val = json.dumps(value, ensure_ascii=False)
        if binding == "ruby":
            val = val.replace("#", r"\#")
        lines.append(indent + ("" if required else marker) + entry.format(json.dumps(key), val))
    return "\n".join([*lines, end])


MEMORY = "opendal::Operator::new(opendal::services::Memory::default())?;"
REGISTRY_SETUP = "let mut registry = prometheus_client::registry::Registry::default();"
METER_SETUP = 'let meter = opentelemetry::global::meter("opendal");'


def rust_minimal(layer: Layer):
    name = layer.name
    lines = [f"use opendal::layers::{name};", ""]
    match layer.slug:
        case "aimd" | "logging":
            expr = f"{name}::default()"
        case "cache":
            lines.append(f"let cache = {MEMORY}")
            expr = f"{name}::new(cache)?"
        case "capability-override":
            expr = f'{name}::from_overrides("write_with_if_not_exists=false")?'
        case "chaos":
            expr = f"{name}::new(0.1)"
        case "concurrent-limit":
            expr = f"{name}::new(16)"
        case "fastmetrics" | "prometheus" | "prometheus-client":
            if layer.slug == "prometheus-client":
                lines.append(REGISTRY_SETUP)
            call = {
                "fastmetrics": "register_global()?",
                "prometheus": "register_default()?",
                "prometheus-client": "register(&mut registry)",
            }[layer.slug]
            lines.append(f"let metrics = {name}::builder().{call};")
            expr = "metrics"
        case "foyer":
            lines.append(
                "let cache = foyer::HybridCacheBuilder::new()\n    .memory(1024)\n    .with_shards(4)\n"
                "    .storage()\n    .build()\n    .await?;"
            )
            expr = f"{name}::new(cache)"
        case "immutable-index":
            lines.extend(
                [f"let mut index = {name}::new();", 'index.insert("reports/summary.csv".to_string());']
            )
            expr = "index"
        case "otel-metrics":
            lines.append(METER_SETUP)
            expr = f"{name}::builder().register(&meter)"
        case "retry":
            expr = f"{name}::new().with_max_times(3)"
        case "route":
            lines.extend(
                [
                    f"let archive = {MEMORY}",
                    f'let routes = {name}::builder().route("archive/**", archive).build()?;',
                ]
            )
            expr = "routes"
        case "throttle":
            expr = f"{name}::new(1_048_576, 8_388_608)"
        case "timeout":
            lines.insert(0, "use std::time::Duration;")
            expr = f"\n    {name}::new()\n        .with_timeout(Duration::from_secs(10))\n        .with_io_timeout(Duration::from_secs(30)),\n"
        case _:
            expr = name if layer.ctor.is_unit_struct or layer.slug == "sanity-check" else f"{name}::new()"
    return "\n".join([*lines, f"let op = op.layer({expr});"])


def rust_full(layer: Layer):
    setters = [
        c
        for c in layer.configs
        if c.rust_method not in ("new", "from_overrides") and c.value_type not in ("custom", "operator")
    ]
    if not setters:
        return None
    lines = []
    if any(c.value_type == "duration" for c in setters):
        lines.append("use std::time::Duration;")
    lines.extend([f"use opendal::layers::{layer.name};", ""])
    ctor = layer.ctor
    mutable = all(c.mut_ref_self for c in setters)
    if mutable:
        if not ctor.has_zero_arg_new:
            return None
        lines.append(f"let mut layer = {layer.name}::new();")
        terminal = None
    elif all(c.is_builder_method for c in setters):
        method = next((m for m in TERMINALS if m in ctor.terminals), None)
        if not ctor.has_builder or method is None:
            return None
        args = ""
        if method == "register":
            if layer.slug == "prometheus-client":
                lines.append(REGISTRY_SETUP)
                args = "&mut registry"
            elif layer.slug == "otel-metrics":
                lines.append(METER_SETUP)
                args = "&meter"
            else:
                return None
        lines.append(f"let layer = {layer.name}::builder()")
        suffix = "?" if ctor.terminals[method][1] else ""
        terminal = f"    .{method}({args}){suffix};"
    else:
        if layer.slug == "cache":
            lines.append(f"let cache = {MEMORY}")
            call = "new(cache)?"
        elif layer.slug == "concurrent-limit":
            call = "new(16)"
        elif ctor.has_zero_arg_new:
            call = "new()"
        else:
            return None
        lines.append(f"let layer = {layer.name}::{call}")
        terminal = "    ;"

    prefix = "// " if mutable else "    // "
    for c in setters:
        if c.summary:
            lines.append(prefix + c.summary)
        if c.rust_method == "with_jitter" or c.rust_method.startswith("without_"):
            call = f".{c.rust_method}()"
        elif layer.slug == "checksum" and c.value_type == "enum":
            call = ".with_write_fast()"
        else:
            call = f".{c.rust_method}({literal('rust', c)})"
        lines.append(prefix + (f"layer{call};" if mutable else call))
    if terminal:
        lines.append(terminal)
    return "\n".join([*lines, "let op = op.layer(layer);"])


def option_metadata(binding, layer):
    fields = {c.name: c for c in layer.configs}
    if binding == "rust":
        options = []
        for c in layer.configs:
            method = c.rust_method
            if method == "new":
                method = f"new({c.name}: ...)"
            elif c.value_type == "bool" and (method == "with_jitter" or method.startswith("without_")):
                method += "()"
            options.append((c.name, method, c.rust_type, None))
    elif binding == "c":
        options = [
            (c.name, f"layer.{layer.registry_name}.{c.registry_key}", f"string ({c.value_type})", None)
            for c in layer.configs
            if c.registry_key
        ]
    else:
        options = OPTIONS[binding][layer.slug]

    configs = {}
    for key, name, ty, unit in options:
        field = fields.get(key)
        if binding == "java" and not field:
            continue
        required = layer.slug == "timeout" and binding in ("ruby", "go", "cpp")
        comments = None
        if layer.slug == "retry" and key == "max_times" and binding in ("go", "cpp"):
            comments = (
                "Set the maximum number of retries per wrapped I/O method call, excluding the first attempt. "
                "The value must be positive."
            )
        default = field.default_value if field and not required else None
        if default is not None:
            if binding != "c" and field.value_type == "duration":
                default = format_duration(binding, default)
            elif binding == "python" and ty == "bool":
                default = str(default == "true")
        configs[key] = present(
            name=name, type=ty, unit=unit, required=required or None, comments=comments, default=default
        )
    return configs


def render_example(binding, language, layer, registry):
    configs = option_metadata(binding, layer)
    note = extra = None
    if binding == "rust":
        minimal, full = rust_minimal(layer), rust_full(layer)
    elif binding == "c":
        minimal = registry_snippet("c", layer, minimal=True)
        full = registry if configs else None
        registry = None
    else:
        fields = {c.name: c for c in layer.configs}
        options = []
        for key, meta in configs.items():
            if key not in fields:
                continue
            field = fields[key]
            if "comments" in meta:
                field = replace(field, comments=meta["comments"])
            options.append((field, meta["name"]))
        if binding == "nodejs" and layer.slug == "logging":
            note = (
                "The Node.js example requires a binding built from OpenDAL's main branch. "
                "The npm package `opendal@0.50.0` supports neither `output` nor `onLog`."
            )
            extra = LOGGING_OPTIONS
        minimal, full = RENDERERS[binding](layer, options)
    return present(
        binding=binding,
        language=language,
        minimal=minimal,
        full=full,
        registry=registry,
        note=note,
        configs=dict(sorted(configs.items())) or None,
        extra_configs=extra,
    )


def java(layer, options):
    name = layer.name
    slug = layer.slug
    if slug in ("cache", "route"):
        if slug == "cache":
            second = "cache"
            build = "CacheLayer layer = CacheLayer.builder(cache).build();"
            var = "layer"
            comment = "Read through op."
        else:
            second = "archive"
            build = 'RouteLayer routes = RouteLayer.builder().route("archive/**", archive).build();'
            var = "routes"
            comment = "Paths under archive/ use the second operator."
        return (
            f"""import org.apache.opendal.AsyncOperator;
import org.apache.opendal.layer.{name};
import java.util.Collections;

try (AsyncOperator base = AsyncOperator.of("memory", Collections.emptyMap());
     AsyncOperator {second} = AsyncOperator.of("memory", Collections.emptyMap());
     {build}
     AsyncOperator op = base.layer({var})) {{
    // {comment}
}}""",
            None,
        )
    expr = {
        "capability-override": 'new CapabilityOverrideLayer("write_with_if_not_exists=false")',
        "chaos": "new ChaosLayer(0.1)",
        "concurrent-limit": "new ConcurrentLimitLayer(16)",
        "hedge": "HedgeLayer.builder().build()",
        "immutable-index": 'new ImmutableIndexLayer("reports/summary.csv")',
        "retry": "RetryLayer.builder().maxTimes(3).build()",
        "throttle": "new ThrottleLayer(1_048_576, 8_388_608)",
        "timeout": "new TimeoutLayer()\n         .withTimeout(java.time.Duration.ofSeconds(10))\n         .withIoTimeout(java.time.Duration.ofSeconds(30))",
    }.get(slug, f"new {name}()")
    minimal = f"""import org.apache.opendal.AsyncOperator;
import org.apache.opendal.layer.*;

try (AsyncOperator base = AsyncOperator.of("memory", java.util.Collections.emptyMap());
     AsyncOperator op = base.layer({expr})) {{
    // Use op here.
}}"""
    if slug not in ("retry", "hedge", "tail-cut", "concurrent-limit", "timeout"):
        return minimal, None
    lines = []
    if any(c.value_type == "duration" for c, _ in options):
        lines.append("import java.time.Duration;")
    arg = "16" if slug == "concurrent-limit" else ""
    lines.extend(
        [
            "import java.util.Collections;",
            "import org.apache.opendal.AsyncOperator;",
            f"import org.apache.opendal.layer.{name};",
            "",
            f"{name} layer = {name}.builder({arg})",
        ]
    )
    for c, method in options:
        if c.value_type in ("custom", "operator") or c.name == "permits":
            continue
        if c.summary:
            lines.append("    // " + c.summary)
        lines.append(f"    // .{method}({literal('java', c)})")
    lines.append("""    .build();
try (AsyncOperator base = AsyncOperator.of("memory", Collections.emptyMap());
     AsyncOperator op = base.layer(layer)) {
    // Use op here.
}""")
    return minimal, "\n".join(lines)


def python(layer, options):
    start = 'import opendal\n\nop = opendal.Operator("memory")\nop = op.layer('
    arg = {
        "capability-override": '"write_with_if_not_exists=false"',
        "concurrent-limit": "16",
        "mime-guess": "",
        "retry": "max_times=3",
        "timeout": "timeout=10, io_timeout=30",
    }[layer.slug]
    minimal = f"{start}opendal.layers.{layer.name}({arg}))"
    if layer.slug not in ("retry", "timeout"):
        return minimal, None
    lines = [f"{start}\n    opendal.layers.{layer.name}("]
    for c, name in options:
        if c.summary:
            lines.append("        # " + c.summary)
        lines.append(f"        # {name}={literal('python', c)},")
    return minimal, "\n".join([*lines, "    )", ")"])


LOGGING_OPTIONS = [
    {
        "name": "output",
        "type": "boolean | 'stderr' | `file://${string}`",
        "required": False,
        "comments": "Write formatted events to stderr (`true` or `'stderr'`) or append to a `file://` URL.",
    },
    {
        "name": "level",
        "type": "'debug' | 'warn' | 'error'",
        "required": False,
        "default": "'debug'",
        "comments": "Minimum severity to emit: `debug`, `warn`, or `error`.",
    },
    {
        "name": "onLog",
        "type": "(event: LogEvent) => void",
        "required": False,
        "comments": "Callback invoked on the Node.js event loop for each structured, redacted operation event.",
    },
]


def nodejs(layer, options):
    start = 'import { Operator, layers } from "opendal";\n\nconst layer = new layers.'
    end = 'const op = new Operator("memory").layer(layer.build());'
    args = {
        "capability-override": '"write_with_if_not_exists=false"',
        "concurrent-limit": "16",
        "logging": "{ output: true }",
        "throttle": "1_048_576, 8_388_608",
    }.get(layer.slug, "")
    ctor = f"{start}{layer.name}({args});"
    setters = {
        "retry": "layer.maxTimes = 3;\n",
        "timeout": "layer.timeout = 10_000;\nlayer.ioTimeout = 30_000;\n",
    }
    minimal = ctor + "\n" + setters.get(layer.slug, "") + end
    if layer.slug == "logging":
        return (
            minimal,
            start
            + """LoggingLayer({
  // Write formatted events to stderr (`true` or `'stderr'`) or append to a `file://` URL.
  // output: true,
  // Minimum severity to emit: `debug`, `warn`, or `error`.
  // level: "debug",
  // Callback invoked on the Node.js event loop for each redacted operation event.
  // onLog(event) { console.log(event); },
});
"""
            + end,
        )
    if layer.slug not in ("retry", "timeout", "concurrent-limit"):
        return minimal, None
    lines = [ctor]
    for c, name in options:
        if c.name == "permits":
            continue
        if c.summary:
            lines.append("// " + c.summary)
        lines.append(f"// layer.{name} = {literal('nodejs', c)};")
    return minimal, "\n".join([*lines, end])


def ruby(layer, options):
    args = {
        "concurrent-limit": "(16)",
        "retry": "",
        "throttle": "(1_048_576, 8_388_608)",
        "timeout": "(10, 30)",
    }[layer.slug]
    name = layer.name.removesuffix("Layer")
    return (
        f"""require "opendal"

op = OpenDal::Operator.new("memory", {{}})
op = op.middleware(OpenDal::Middleware::{name}.new{args})""",
        None,
    )


def go(layer, options):
    start = 'import (\n\t"log"\n'
    operator = """
	opendal "github.com/apache/opendal/bindings/go"
)

op, err := opendal.NewOperator(
	"memory", opendal.OperatorOptions{},
"""
    end = ")\nif err != nil {\n\tlog.Fatal(err)\n}\ndefer op.Close()"
    timed = start + '\t"time"\n' + operator
    if layer.slug == "timeout":
        return timed + "\topendal.WithTimeout(10*time.Second, 30*time.Second),\n" + end, None
    minimal = start + operator + "\topendal.WithRetry(opendal.RetryMaxTimes(3)),\n" + end
    optional_time = '\t// "time" // Uncomment for RetryMinDelay or RetryMaxDelay.\n'
    lines = [start + optional_time + operator + "\topendal.WithRetry("]
    for c, name in options:
        if c.summary:
            lines.append("\t\t// " + c.summary)
        call = name if name.endswith("()") else f"{name}({literal('go', c)})"
        lines.append(f"\t\t// opendal.{call},")
    return minimal, "\n".join([*lines, "\t),", end])


def cpp(layer, options):
    start = '#include <memory>\n#include <vector>\n#include "opendal.hpp"\n\n'
    timed = "#include <chrono>\n" + start
    vector = "std::vector<std::unique_ptr<opendal::OperatorOption>> options;\n"
    end = '\nopendal::Operator op("memory", {}, std::move(options));'
    if layer.slug == "timeout":
        return (
            timed
            + vector
            + "options.push_back(opendal::WithTimeout(std::chrono::seconds(10), std::chrono::seconds(30)));"
            + end,
            None,
        )
    minimal = start + vector + "options.push_back(opendal::WithRetry());" + end
    lines = [timed + "opendal::RetryConfig retry;"]
    for c, name in options:
        if c.summary:
            lines.append("// " + c.summary)
        lines.append(f"// retry.{name} = {literal('cpp', c)};")
    return minimal, "\n".join([*lines, vector + "options.push_back(opendal::WithRetry(retry));" + end])


def dotnet(layer, options):
    start = 'using OpenDAL;\nusing OpenDAL.Layer;\n\nusing var baseOp = new Operator("memory");\nusing var op = baseOp.WithLayer(new '
    timed = "using System;\n" + start
    args = {
        "capability-override": '("write_with_if_not_exists=false")',
        "concurrent-limit": "(16)",
        "mime-guess": "()",
        "retry": " { MaxTimes = 3 }",
        "throttle": "(1_048_576, 8_388_608)",
        "timeout": " {\n    Timeout = TimeSpan.FromSeconds(10),\n    IoTimeout = TimeSpan.FromSeconds(30),\n}",
    }[layer.slug]
    minimal = (timed if layer.slug == "timeout" else start) + layer.name + args + ");"
    if layer.slug not in ("retry", "timeout"):
        return minimal, None
    lines = [timed + layer.name, "{"]
    for c, name in options:
        if c.summary:
            lines.append("    // " + c.summary)
        lines.append(f"    // {name} = {literal('dotnet', c)},")
    return minimal, "\n".join([*lines, "});"])


RENDERERS = {
    "java": java,
    "python": python,
    "nodejs": nodejs,
    "ruby": ruby,
    "go": go,
    "cpp": cpp,
    "dotnet": dotnet,
}
