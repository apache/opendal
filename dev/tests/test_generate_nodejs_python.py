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
import inspect
import re
from dataclasses import replace
from pathlib import Path

import pytest

from odev.generate import capability, checksum, core_options, metadata, nodejs, parser, python, rust, rustdoc
from odev.generate import python_options as py
from odev.generate.core_options import OptionField, OptionKind
from odev.generate.output import Output
from odev.generate.parser import AttrDeprecated, Config, ConfigType, Service
from odev.lint.rust_ast import text

ROOT = Path(__file__).resolve().parents[2]
TYPES = ROOT / "rust/core/src/types"
PYTHON = ROOT / "bindings/python"
PACKAGE = PYTHON / "python/opendal"
NODE_OPTIONS = {o.name: o for o in nodejs.OPTIONS}
PY_OPTIONS = {o.name: o for o in py.OPTIONS}


def test_checked_in_bindings(monkeypatch):
    monkeypatch.chdir(ROOT)
    services = parser.parse(Path("rust/core/src/services")) | parser.parse(Path("rust/services"))
    node = Path("bindings/nodejs")
    binding = Path("bindings/python")
    expected = {
        node / "config.d.ts",
        *(
            node / "src" / f"{name}.rs"
            for name in ("capability", "checksum", "config_schema", "error_kind", "metadata")
        ),
        *(
            node / "src/options" / f"{name}.rs"
            for name in (
                "compose",
                "compose_source",
                "copy",
                "delete",
                "deleter",
                "list",
                "read",
                "reader",
                "rename",
                "restore",
                "stat",
                "write",
            )
        ),
        binding / "src/capability.rs",
        binding / "src/metadata.rs",
        binding / "src/services.rs",
        binding / "src/options/generated.rs",
        binding / "python/opendal/config.py",
        binding / "python/opendal/options.py",
    }
    out = Output.check()
    nodejs.generate(out, services)
    python.generate(out, services)
    assert out.files.keys() == expected
    for path, content in out.files.items():
        assert path.read_bytes() == content.encode(), path


@pytest.fixture
def structs():
    return {s.name: s for s in core_options.parse(TYPES / "options.rs")}


@pytest.fixture(scope="module")
def names():
    return py.Names(
        {f.name for f in capability.parse(TYPES / "capability.rs")},
        {a.name for a in metadata.parse_accessors(TYPES / "metadata.rs")},
        python.exception_names(PYTHON / "src/errors.rs"),
    )


@pytest.fixture
def classes(structs, names):
    return [py.options_class(spec, structs, names) for spec in py.OPTIONS]


@pytest.mark.parametrize("generator", [nodejs, python])
def test_metadata_checksum_drift(generator):
    with pytest.raises(ValueError, match="Metadata::checksum changed"):
        generator.metadata_field(metadata.MetadataAccessor("checksum", "Option<&str>", ""))


def test_node_service_configs():
    services = {
        "memory": Service(Path(), []),
        "r2": Service(
            Path(),
            [
                Config("custom_map", ConfigType.HASH_MAP, False),
                Config("timeout", ConfigType.DURATION, False),
                Config(
                    "access_key",
                    ConfigType.STRING,
                    False,
                    AttrDeprecated("1.0", "Use `custom_map`."),
                    "Create with [`Operator::new`].\nFails with `ErrorKind::ConfigInvalid`. */",
                ),
            ],
        ),
        "gcs": Service(Path(), []),
    }
    configs, maps, durations = nodejs.service_configs(services, ["services-s3"], ["ConfigInvalid"])
    assert [c["scheme"] for c in configs] == ["memory", "r2"]
    key, mapping, timeout = configs[1]["fields"]
    assert key == {
        "js_name": "accessKey",
        "ts_type": "string",
        "required": True,
        "doc": r"Create with `Operator`. Fails with `ErrorKind.ConfigInvalid`. *\/",
        "deprecated": "Since 1.0: Use `customMap`.",
    }
    assert mapping["ts_type"] == "Record<string, string>" and not mapping["required"]
    assert timeout["doc"] == "Duration in milliseconds." and not timeout["required"]
    assert maps == [{"scheme": "r2", "feature": "services-s3", "fields": ["custom_map"]}]
    assert durations == [{"scheme": "r2", "feature": "services-s3", "fields": ["timeout"]}]


@pytest.mark.parametrize(
    ("keys", "error"),
    [
        (["scheme"], "collides"),
        (["access_key", "access_key"], "duplicate camelCase"),
        (["key_2"], "round-trip"),
    ],
)
def test_node_config_rejects_ambiguous_keys(keys, error):
    service = Service(Path(), [Config(k, ConfigType.STRING, False) for k in keys])
    with pytest.raises(ValueError, match=error):
        nodejs.service_configs({"memory": service}, [], [])


def test_python_config_docs_and_types():
    field = Config(
        "root",
        ConfigType.STRING,
        False,
        comments='[`Operator::new`] returns `NotFound`.\nSee [`api`](https://example.org). Path "x\\y"',
    )
    assert python.config_field_type(field) == "str | os.PathLike[str]"
    doc = python.config_field_doc(field, {"NotFound": "Missing"})
    assert ast.literal_eval('"""' + doc + '"""') == (
        '`Operator` raises `opendal.exceptions.Missing`. See [`api`](https://example.org). Path "x\\y"'
    )
    assert python.config_field_type(replace(field, value=ConfigType.DURATION)) == "str | timedelta"
    assert python.config_field_type(replace(field, value=ConfigType.HASH_MAP)) == "dict[str, str]"


def test_python_manifest_and_exceptions(tmp_path):
    path = tmp_path / "Cargo.toml"
    path.write_text("[features]\nservices-platform-z=[]\nservices-platform-a=[]\nother=[]")
    assert python.platform_features(path) == "services-platform-a,services-platform-z"
    path.write_text("[features]\nservices-s3=[]")
    with pytest.raises(ValueError, match="services-platform"):
        python.platform_features(path)
    with pytest.raises(ValueError, match="ErrorKind"):
        python.exception_names(path)


def test_node_checksum_fields_and_variants(monkeypatch):
    core = checksum.parse(TYPES / "checksum.rs")
    with pytest.raises(ValueError, match="map each core Checksum field"):
        nodejs.checksum_context(replace(core, fields=core.fields + [("extra", [])]))
    table = checksum.WRITE_CHECKSUMS
    for wanted in (checksum.WriteChecksumForm.DIGEST, checksum.WriteChecksumForm.ALGORITHM):
        for forms in [tuple(pair for pair in table if pair[1] != wanted), (*table, ("Extra", wanted))]:
            monkeypatch.setattr(checksum, "WRITE_CHECKSUMS", forms)
            with pytest.raises(ValueError, match=f"one WriteChecksum variant of form {wanted}"):
                nodejs.checksum_context(core)


@pytest.mark.parametrize("name", sorted(PY_OPTIONS))
def test_new_fields_use_core_defaults(name, structs, names):
    core = structs[name]
    defaults = {
        "enabled": (OptionKind.BOOL, "false"),
        "count": (OptionKind.USIZE, "0"),
        "selection": (OptionKind.BYTES_RANGE, "Default::default()"),
        "value": (OptionKind.OPTION_STRING, "None"),
    }
    core.fields.extend(OptionField(k, kind, []) for k, (kind, _) in defaults.items())
    js = nodejs.options_context(NODE_OPTIONS[name], structs, names.capabilities)
    cls = py.options_class(PY_OPTIONS[name], structs, names)
    assert defaults.keys().isdisjoint(f["name"] for f in js["fields"])
    assert defaults.keys().isdisjoint(f.name for f in cls.fields)
    js_expr = {c["name"]: c["expr"] for c in js["conversions"]}
    py_expr = {c["name"]: c["expr"] for c in cls.conversion}
    for key, (_, expr) in defaults.items():
        assert js_expr[key] == "Default::default()"
        assert py_expr[key] == expr


@pytest.mark.parametrize("name", sorted(NODE_OPTIONS))
def test_core_options_drift(name, structs, names):
    core = structs[name]
    js = NODE_OPTIONS[name]
    spec = PY_OPTIONS["ReadOptions" if name == "ReaderOptions" else name]
    common = {o.core.removeprefix("ReaderOptions::") for o in spec.options}
    for field in core.fields:
        if field.name not in js.fields:
            continue
        kind = field.kind
        field.kind = OptionKind.OPTION_STRING if kind == OptionKind.BOOL else OptionKind.BOOL
        with pytest.raises(ValueError, match=f"{name}::{field.name} is"):
            nodejs.options_context(js, structs, names.capabilities)
        if field.name in common and (name != "ReaderOptions" or field.name == "prefetch"):
            with pytest.raises(ValueError, match=f"{name}::{field.name} has kind"):
                py.options_class(spec, structs, names)
        field.kind = kind
    del structs[name]
    with pytest.raises(ValueError, match=name):
        nodejs.options_context(js, structs, names.capabilities)
    with pytest.raises(ValueError, match=name):
        py.options_class(spec, structs, names)


def test_missing_fields_and_rewrites(structs, names):
    read = structs["ReadOptions"]
    for build in (
        lambda: nodejs.options_context(NODE_OPTIONS["ReadOptions"], structs, names.capabilities),
        lambda: py.options_class(PY_OPTIONS["ReadOptions"], structs, names),
    ):
        old = read.fields
        read.fields = [f for f in old if f.name != "override_content_type"]
        with pytest.raises(ValueError, match="no field override_content_type"):
            build()
        read.fields = old
        old_doc = read.doc
        read.doc = ["Different description."]
        with pytest.raises(ValueError, match="docs no longer contain"):
            build()
        read.doc = old_doc
    structs["WriteOptions"].unmirrored.clear()
    with pytest.raises(ValueError, match="unmirrored field checksum"):
        nodejs.options_context(NODE_OPTIONS["WriteOptions"], structs, names.capabilities)
    with pytest.raises(ValueError, match="unmirrored fields"):
        py.options_class(PY_OPTIONS["WriteOptions"], structs, names)


def test_node_option_forms(structs, names):
    spec = NODE_OPTIONS["ReadOptions"]
    missing = replace(spec, docs={k: v for k, v in spec.docs.items() if k != "size"})
    with pytest.raises(ValueError, match="size needs a JS doc"):
        nodejs.options_context(missing, structs, names.capabilities)
    with pytest.raises(ValueError, match="infallible"):
        nodejs.options_context(replace(spec, path_type="Read"), structs, names.capabilities)
    spec = NODE_OPTIONS["WriteOptions"]
    partial = replace(spec, fields={k: v for k, v in spec.fields.items() if k != "checksum"}, rewrites=())
    ctx = nodejs.options_context(partial, structs, names.capabilities)
    assert "checksum" not in {c["name"] for c in ctx["conversions"]}


def test_node_doc_links_and_names(names):
    lines = [
        "Use [`Self::override_content_type`], `range`, `if_none_match` and `Capability::read_with_if_match`.",
        "Unknown `Capability::future` and [a][b] stay.",
        "Read the [contract][crate::docs::specs::conditional_operations].",
        "The call returns",
        "[`crate::ErrorKind::NotFound`].",
        "",
        nodejs.PERFORMANCE_GUIDE,
        "",
        "  - `Some(0)` has the same behavior as `None`.",
    ]
    assert nodejs.js_doc(lines, NODE_OPTIONS["ReadOptions"], names.capabilities).splitlines() == [
        "Use `contentType`, `range`, `ifNoneMatch` and `Capability.readWithIfMatch`.",
        "Unknown `Capability::future` and [a][b] stay.",
        "Read the [contract](https://opendal.apache.org/docs/specifications/conditional-operations/).",
        "The call produces",
        "an error of kind `NotFound`.",
        "",
        "  - `0` has the same behavior as omitting it.",
    ]


def test_python_doc_rewrites(names):
    doc = py.py_doc(
        [
            "Set [`Self::if_match`]. See `Metadata::etag` and `Some(0)`.",
            "Returns",
            "[`crate::ErrorKind::NotFound`].",
            "Use `crate::Capability::read_with_if_match`.",
            "",
            "Keep this. See `crate::layers::RetryLayer`. Keep this too.",
            "",
            nodejs.PERFORMANCE_GUIDE,
        ],
        "ReadOptions",
        names,
        {"Self::if_match": "if_match"},
    )
    assert doc == (
        "Set `if_match`. See `Metadata.etag` and `0`.\nRaises\n`opendal.exceptions.NotFound`.\n"
        "Use `op.capability().read_with_if_match`.\n\nKeep this. Keep this too."
    )
    for lines, error in [
        ([], "no doc comment"),
        ([nodejs.PERFORMANCE_GUIDE], "applies to Python"),
        (["`Self::unknown`"], "has no Python name"),
    ]:
        with pytest.raises(ValueError, match=error):
            py.py_doc(lines, "ReadOptions", names, {})


@pytest.mark.parametrize("value", ['"leading', 'ending""', 'a"""b', r"one\two", '"start\n\nend"""'])
def test_python_docstrings_round_trip(value):
    source = "class Options:\n" + py.docstring(value.splitlines())
    assert inspect.cleandoc(ast.get_docstring(ast.parse(source).body[0], clean=False)) == value


@pytest.mark.parametrize(
    ("options", "docs", "error"),
    [
        ((py.Option("version", py.OPTION_STRING),) * 2, {}, "lists version twice"),
        (
            (py.Option("version", py.OPTION_STRING), py.Option("other", py.OPTION_STRING, "version")),
            {},
            "sets core version twice",
        ),
        ((), {"oops": ["doc"]}, "unlisted options"),
        ((py.Option("offset", py.BYTES_RANGE, "range"),), {"offset": ["doc"]}, "only one of offset and size"),
        ((py.Option("size", py.BYTES_RANGE, "range"),), {}, "size needs a Python doc"),
        ((py.Option("length", py.BYTES_RANGE, "range"),), {}, "only offset and size"),
        ((py.Option("prefetch", py.USIZE, "ReaderOpts::prefetch"),), {}, "ReaderOpts not found"),
        ((py.Option("concurrent", py.USIZE, "ReadOptions::concurrent"),), {}, "without ReadOptions::"),
    ],
)
def test_bad_python_option_rows(options, docs, error, structs, names):
    spec = py.Options("ReadOptions", options, docs=docs)
    with pytest.raises(ValueError, match=error):
        py.options_class(spec, structs, names)


@pytest.mark.parametrize(
    ("name", "kind", "bad_type"),
    [
        ("version", OptionKind.OPTION_STRING, "String"),
        ("checksum", OptionKind.BOOL, "Option<String>"),
    ],
)
def test_python_rejects_unsupported_lowerings(name, kind, bad_type, structs, names):
    spec = py.Options("StatOptions", (py.Option(name, py.OptionType(kind, bad_type)),))
    with pytest.raises(ValueError, match="unsupported Rust type"):
        py.options_class(spec, structs, names)


def test_python_special_fields(structs, names):
    write = PY_OPTIONS["WriteOptions"]
    with pytest.raises(ValueError, match="checksum needs a Python doc"):
        py.options_class(replace(write, docs={}), structs, names)
    spec = replace(write, options=write.options + (py.Option("checksum", py.BOOL, "append"),))
    with pytest.raises(ValueError, match="lists checksum twice"):
        py.options_class(spec, structs, names)
    spec = replace(write, rewrites=(("See `WriteChecksum`", ""),))
    with pytest.raises(ValueError, match="docs no longer contain"):
        py.options_class(spec, structs, names)
    write_core = structs["WriteOptions"]
    write_core.fields.append(write_core.fields[0])
    with pytest.raises(ValueError, match="duplicate field"):
        py.options_class(write, structs, names)


def test_python_keyword_types(classes, monkeypatch):
    with pytest.raises(ValueError, match="not generated"):
        py.render_options(classes[:-1])
    with pytest.raises(ValueError, match="OPTIONS_PY_ORDER"):
        py.render_options([*classes, replace(classes[0], name="ExtraOptions")])
    write = next(c for c in classes if c.name == "WriteOptions")
    chunk = next(f for f in write.fields if f.name == "chunk")
    chunk.py_type = "str"
    with pytest.raises(ValueError, match="OpenKwargs.chunk"):
        py.render_options(classes)
    monkeypatch.setattr(py, "KWARGS_ACCEPT_NONE", {("ListOptions", "missing")})
    with pytest.raises(ValueError, match="KWARGS_ACCEPT_NONE"):
        py.render_options(classes)


def test_documented_names_exist_in_bindings(classes, names):
    docs = py.render_options(classes)
    errors = {
        c.name
        for c in ast.parse((PACKAGE / "exceptions.pyi").read_bytes()).body
        if isinstance(c, ast.ClassDef)
    }
    capabilities = {
        m.name
        for m in ast.walk(ast.parse((PACKAGE / "capability.pyi").read_bytes()))
        if isinstance(m, ast.FunctionDef)
    }
    checks = set(re.findall(r"`op\.capability\(\)\.(\w+)`", docs))
    raised = set(re.findall(r"`opendal\.exceptions\.(\w+)`", docs))
    assert {"list_with_start_after", "stat_with_if_match", "write_with_checksum"} <= checks <= capabilities
    assert {"NotFound", "Unsupported", "ChecksumMismatch"} <= raised <= errors
    assert set(names.exceptions.values()) <= errors
    assert not re.search(r"crate::|Capability::|ErrorKind::|Metadata::|Self::", docs)
    assert set(names.exceptions) == set(rustdoc.error_kind_variants(TYPES / "error.rs"))


def test_python_reader_conversion(classes):
    read = next(c for c in classes if c.name == "ReadOptions")
    source = rust.parse(PYTHON / "src/options.rs")
    [conversion] = [
        impl
        for impl in rust.items(source, "impl_item")
        if text(impl.child_by_field_name("type")).endswith("::ReaderOptions")
        and text(impl.child_by_field_name("trait")) == "From<ReadOptions>"
    ]
    assignments = dict(re.findall(r"options\.(\w+)\s*=\s*opts\s*\.(\w+)", text(conversion)))
    assert {"prefetch", "concurrent", "content_length_hint"} <= assignments.keys()
    assert assignments == {key: key for key in read.open_read_keys if key not in ("offset", "size")}
    assert {"offset", "size"} <= set(read.open_read_keys)
    assert "limit" not in read.open_read_keys


def test_python_operator_signatures_and_forwarding(classes):
    by_name = {c.name: c for c in classes}
    operations = {
        c.name.removesuffix("Options").lower(): (c.name, set())
        for c in classes
        if c.name not in ("DeleterOptions", "ComposeSourceOptions")
    }
    operations.update(
        {
            "delete_many": ("DeleterOptions", set()),
            "scan": ("ListOptions", {"recursive", "glob"}),
            "presign_stat": ("StatOptions", {"if_version_match", "if_version_not_match", "checksum"}),
            "presign_read": (
                "ReadOptions",
                {"concurrent", "chunk", "prefetch", "limit", "if_version_not_match", "content_length_hint"},
            ),
            "presign_write": (
                "WriteOptions",
                {"append", "chunk", "concurrent", "if_version_not_match", "expires"},
            ),
            "presign_delete": (
                "DeleteOptions",
                {
                    "recursive",
                    "if_match",
                    "if_none_match",
                    "if_version_match",
                    "if_version_not_match",
                    "if_not_changed",
                },
            ),
        }
    )
    stubs = {
        (c.name, m.name): m.args
        for c in ast.parse((PACKAGE / "operator.pyi").read_bytes()).body
        if isinstance(c, ast.ClassDef)
        for m in c.body
        if isinstance(m, ast.FunctionDef)
    }
    methods = {}
    for impl in rust.items(rust.parse(PYTHON / "src/operator.rs"), "impl_item"):
        owner = text(impl.child_by_field_name("type"))
        for method in rust.items(impl.child_by_field_name("body"), "function_item"):
            methods[owner, rust.name(method)] = method

    for owner in ("Operator", "AsyncOperator"):
        assert ast.unparse(stubs[owner, "open"].kwarg.annotation) == "Unpack[OpenKwargs]"
        for operation, (name, omitted) in operations.items():
            method = methods[owner, operation]
            expected = {
                f.name: "false" if f.rust_type == "bool" else "None"
                for f in by_name[name].fields
                if f.name not in omitted
            }
            [attr] = [a for a in rust.attributes(method) if text(a).startswith("#[pyo3(signature")]
            [params] = rust.items(attr.named_children[0].child_by_field_name("arguments"), "token_tree")
            args = ast.parse(f"def method{text(params)}: ...").body[0].args
            assert {
                arg.arg: ast.unparse(default) for arg, default in zip(args.kwonlyargs, args.kw_defaults)
            } == expected
            stub = stubs[owner, operation]
            assert [arg.arg for arg in args.kwonlyargs] == [arg.arg for arg in stub.kwonlyargs]
            assert [ast.unparse(default).lower() for default in stub.kw_defaults] == [
                expected[arg.arg].lower() for arg in stub.kwonlyargs
            ]
            if operation == "scan":
                continue
            literals = [
                decl.child_by_field_name("value")
                for decl in rust.items(method.child_by_field_name("body"), "let_declaration")
            ]
            [literal] = [v for v in literals if v and v.type == "struct_expression" and rust.name(v) == name]
            forwarded = {}
            for field in literal.child_by_field_name("body").named_children:
                if field.type == "shorthand_field_initializer":
                    forwarded[text(field)] = text(field)
                elif field.type == "field_initializer":
                    key = text(field.child_by_field_name("field"))
                    value = field.child_by_field_name("value")
                    forwarded[key] = text(value).split(".", 1)[0].strip()
            assert {key: forwarded[key] for key in expected} == {key: key for key in expected}
