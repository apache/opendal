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

import ast
import json
import re
from pathlib import Path

import pytest

from odev import generate
from odev.generate import layer_parser, layers_docs, nodejs, python, rust

ROOT = Path(__file__).resolve().parents[2]
BINDINGS = ROOT / "bindings"


@pytest.fixture(scope="module")
def layers():
    with pytest.MonkeyPatch.context() as patch:
        patch.chdir(ROOT)
        return {layer.slug: layer for layer in layer_parser.parse()}


@pytest.fixture(scope="module")
def catalog():
    with pytest.MonkeyPatch.context() as patch:
        patch.chdir(ROOT)
        out = generate.Output.check()
        generate.run("docs", out)
        path = Path("website/data/layers.json")
        assert out.files[path].encode() == path.read_bytes()
        return json.loads(out.files[path])


def test_registry_keys_are_documented(layers):
    assert len(layers) >= 28
    for slug, layer in layers.items():
        assert layer.description, slug
        documented = {c.registry_key for c in layer.configs if c.registry_key}
        assert layer.registry_keys <= documented, slug


def test_config_metadata(layers):
    retry = layers["retry"]
    assert (retry.name, retry.feature, retry.registry_name) == ("RetryLayer", "layers-retry", "retry")
    fields = {c.name: c for c in retry.configs}
    times = fields["max_times"]
    assert (times.value_type, times.default_value, times.registry_key) == ("integer", "3", "max_times")
    assert not times.rust_only
    assert fields["notify"].rust_only and fields["notify"].registry_key is None
    write = next(c for c in layers["checksum"].configs if c.name == "write")
    assert (write.value_type, write.default_value, write.registry_key) == ("enum", "fast", "write")
    assert {"crc32c", "none"} <= set(write.values)
    overrides = next(c for c in layers["capability-override"].configs if c.name == "overrides")
    assert overrides.example == "write_with_if_not_exists=false"
    assert [(c.name, c.example, c.rust_type) for c in layers["throttle"].configs] == [
        ("bandwidth", "1048576", "u32"),
        ("burst", "8388608", "u32"),
    ]
    for slug in ("fastmetrics", "prometheus", "prometheus-client", "otel-metrics"):
        ctor = layers[slug].ctor
        assert ctor.has_builder and not ctor.has_new and ctor.terminals, slug
    keys = next(c for c in layers["immutable-index"].configs if c.name == "keys")
    assert keys.mut_ref_self and keys.takes_owned_string and keys.rust_type == "String"


def test_registry_alias_and_rust_only_hook(tmp_path):
    path = tmp_path / "lib.rs"
    path.write_text(
        """
        /// Manages requests.
        pub struct DemoLayer;
        impl DemoLayer {
            /// A custom hook.
            pub fn with_hook<H>(self, hook: H) where H: Hook + Send + Sync + 'static {}
            /// Maximum wait time.
            /// <!-- @registry-key max_wait -->
            #[deprecated]
            pub fn with_deadline(self, duration: std::time::Duration) {}
        }
        pub fn register_demo_layer(registry: &Registry) {
            registry.register_layer("demo", |opts| opts.get(r#"max_wait"#));
        }
        """,
        encoding="utf-8",
    )
    layer = layer_parser.parse_layer("demo", "layers-demo", [path])
    assert layer.registry_keys == {"max_wait"}
    deadline, hook = layer.configs
    assert (deadline.name, deadline.registry_key, deadline.value_type) == ("deadline", "max_wait", "duration")
    assert deadline.deprecated is not None
    assert hook.rust_only and hook.rust_type == "impl Hook"
    assert '"layer.demo.max_wait": "10s"' in layers_docs.registry_snippet("nodejs", layer)


def test_binding_configs_follow_registered_options(monkeypatch, layers):
    monkeypatch.setattr(layer_parser, "parse", lambda: list(layers.values()))
    node, durations = nodejs.layer_configs(["layers-retry", "layers-throttle", "layers-logging"])
    assert [c["name"] for c in node] == ["capability_override", "retry", "throttle"]
    assert [(f["js_name"], f["ts_type"], f["required"]) for f in node[-1]["fields"]] == [
        ("bandwidth", "number", True),
        ("burst", "number", True),
    ]
    retry = {f["js_name"]: f for f in node[1]["fields"]}
    assert "notify" not in retry
    assert retry["minDelay"]["ts_type"] == "number" and "milliseconds" in retry["minDelay"]["doc"]
    assert durations == [{"name": "retry", "fields": ["min_delay", "max_delay"]}]
    py = python.layer_configs(["layers-retry", "layers-logging"])
    assert [c["name"] for c in py] == ["capability_override", "logging", "retry"]
    assert py[1]["fields"] == []
    assert {f["name"]: f["py_type"] for f in py[2]["fields"]} == {
        "jitter": "bool",
        "factor": "float",
        "max_times": "int",
        "min_delay": "timedelta",
        "max_delay": "timedelta",
    }


def test_catalog_coverage(layers, catalog):
    assert sorted(s for cat in catalog["categories"] for s in cat["slugs"]) == sorted(layers)
    assert [doc["slug"] for doc in catalog["layers"]] == sorted(layers)
    for doc in catalog["layers"]:
        assert doc["examples"][0]["binding"] == "rust"
        names = {c["name"] for c in doc["configs"]}
        for example in doc["examples"]:
            assert example.get("configs", {}).keys() <= names, (doc["slug"], example["binding"])
    retry = next(d for d in catalog["layers"] if d["slug"] == "retry")
    examples = {e["binding"]: e for e in retry["examples"]}
    assert (
        list(examples)
        == [b["id"] for b in catalog["bindings"]]
        == ["rust", "java", "python", "nodejs", "ruby", "go", "c", "cpp", "dotnet"]
    )
    assert examples["python"]["configs"]["min_delay"]["unit"] == "seconds"
    assert examples["python"]["registry"]
    js_delay = examples["nodejs"]["configs"]["min_delay"]
    assert (js_delay["name"], js_delay["unit"]) == ("minDelay", "ms")


@pytest.mark.parametrize(
    ("binding", "value", "expected"),
    [
        ("rust", "500ms", "Duration::from_millis(500)"),
        ("java", "60s", "Duration.ofSeconds(60)"),
        ("python", "500ms", "0.5"),
        ("ruby", "1m", "60"),
        ("nodejs", "10s", "10_000"),
        ("go", "1s", "1*time.Second"),
        ("cpp", "30s", "std::chrono::seconds(30)"),
        ("dotnet", "10s", "TimeSpan.FromSeconds(10)"),
    ],
)
def test_durations(binding, value, expected):
    assert layers_docs.format_duration(binding, value) == expected


def test_rust_snippets_match_constructors(layers, catalog):
    for doc in catalog["layers"]:
        layer = layers[doc["slug"]]
        example = doc["examples"][0]
        for kind in ("minimal", "full", "registry"):
            if kind not in example:
                continue
            code = example[kind]
            active = re.sub(r'^([ \t]*)// (?=\.|layer\.|\(")', r"\1", code, flags=re.MULTILINE)
            for snippet in (code, active):
                body = (
                    f"async fn check(op: opendal::Operator) -> opendal::Result<()> {{\n{snippet}\nOk(())\n}}"
                )
                rust.parse_source(body.encode(), f"{layer.slug} {kind}")
            if not layer.ctor.has_new:
                assert f"{layer.name}::new(" not in active
            for c in layer.configs:
                if c.mut_ref_self:
                    assert f"// .{c.rust_method}(" not in code
            if kind == "registry":
                pairs = [line.strip() for line in active.splitlines() if line.strip().startswith('("')]
                assert len(pairs) == 1 + sum(c.registry_key is not None for c in layer.configs)
                for pair in pairs:
                    assert ".to_string(), " in pair and pair.endswith(".to_string()),")


def test_binding_snippets(catalog):
    for doc in catalog["layers"]:
        for example in doc["examples"]:
            binding = example["binding"]
            for kind in ("minimal", "full", "registry"):
                if kind not in example:
                    continue
                code = example[kind]
                if doc["slug"] == "capability-override":
                    assert '"..."' not in code
                if binding == "java" and kind == "full":
                    assert "AsyncOperator base =" in code
                if binding == "python":
                    ast.parse(code)
                if binding == "go":
                    assert "import " in code
                    active = [
                        line.strip() for line in code.splitlines() if not line.lstrip().startswith("//")
                    ]
                    assert ('"time"' in active) == any("time." in line for line in active)
                    if "time." in code:
                        assert '"time"' in code
                if binding == "c":
                    assert '#include "opendal.h"' in code
                if binding == "cpp":
                    assert '#include "opendal.hpp"' in code
                if binding == "dotnet" and "TimeSpan." in code:
                    assert "using System;" in code or "System.TimeSpan." in code

    logging = next(d for d in catalog["layers"] if d["slug"] == "logging")
    node = next(e for e in logging["examples"] if e["binding"] == "nodejs")
    assert [c["name"] for c in node["extra_configs"]] == ["output", "level", "onLog"]
    assert "0.50.0" in node["note"]


def test_native_layers_match_binding_sources(catalog):
    def names(path, pattern):
        return re.findall(pattern, (BINDINGS / path).read_text(encoding="utf-8"), re.MULTILINE)

    expected = {
        "java": [
            p.stem for p in (BINDINGS / "java/src/main/java/org/apache/opendal/layer").glob("*Layer.java")
        ],
        "python": names("python/python/opendal/layers.pyi", r"^class (\w+Layer)\(Layer\):"),
        "nodejs": [
            rust.name(s)
            for s in rust.items(rust.parse(BINDINGS / "nodejs/src/layer.rs"), "struct_item")
            if rust.public(s) and re.fullmatch(r"\w+Layer", rust.name(s))
        ],
        "ruby": names("ruby/src/middlewares.rs", r'define_class\("(\w+)"'),
        "go": names("go/layer.go", r"^func With(\w+)\(.*\) OperatorOption \{"),
        "cpp": names("cpp/include/layer.hpp", r"std::unique_ptr<OperatorOption> With(\w+)\("),
        "dotnet": [p.stem for p in (BINDINGS / "dotnet/OpenDAL/Layer").glob("*Layer.cs")],
    }
    for binding, classes in expected.items():
        rendered = [
            doc["slug"] for doc in catalog["layers"] if any(e["binding"] == binding for e in doc["examples"])
        ]
        assert rendered == sorted(
            re.sub(r"(?<!^)([A-Z])", r"-\1", name.removesuffix("Layer")).lower() for name in classes
        ), binding
