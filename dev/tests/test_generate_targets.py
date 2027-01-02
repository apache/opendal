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
from pathlib import Path

import pytest

from odev import generate
from odev.generate import capabilities_docs as caps
from odev.generate import capability, core_options, docs, dotnet, metadata, ocaml, ruby, rust
from odev.generate.metadata import MetadataKind
from odev.generate.parser import Config, ConfigType
from odev.lint import generated

ROOT = Path(__file__).resolve().parents[2]
TYPES = ROOT / "rust/core/src/types"


def test_generated_lint_reads_without_writing(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(generate, "TARGETS", ("ruby",))
    (tmp_path / "rust").symlink_to(ROOT / "rust", target_is_directory=True)
    (tmp_path / "rustfmt.toml").symlink_to(ROOT / "rustfmt.toml")
    generate.run("rb", generate.Output())
    assert not list(generated.check(generated.LINTS))
    target = Path("bindings/ruby/src/metadata.rs")
    lines = target.read_bytes().splitlines(keepends=True)
    for data, line, expected in [
        (b"".join(lines) + b"extra", len(lines) + 1, "<end of file>"),
        (lines[0] + b"changed", 2, lines[1].decode().rstrip()),
        (None, 1, lines[0].decode().rstrip()),
    ]:
        if data is not None:
            target.write_bytes(data)
        else:
            target.unlink()
        [(_, error)] = generated.check(generated.LINTS)
        assert "just generate ruby" in error.headline
        assert error.location == f"{target.as_posix()}:{line}"
        assert error.snippet == f"{line:>4} | {expected}"
        assert (target.read_bytes() if target.exists() else None) == data


def test_ruby_predicate_names():
    assert ruby.ruby_method_name("is_deleted", MetadataKind.BOOL) == "deleted?"
    assert ruby.ruby_method_name("is_current", MetadataKind.OPTION_BOOL) == "current?"
    assert ruby.ruby_method_name("etag", MetadataKind.OPTION_STR) == "etag"
    assert ruby.ruby_method_name("is_x", MetadataKind.OPTION_STR) == "is_x"


def test_ocaml_accessors():
    assert ocaml.ocaml_doc("see [x] @a {b}") == r"see \[x\] \@a \{b\}"
    fields = metadata.parse(TYPES / "metadata.rs")
    accessors = list(ocaml.metadata_accessors(fields))
    assert [a["name"] for a in accessors[:3]] == ["mode", "is_file", "is_dir"]
    assert next(a["ocaml_type"] for a in accessors if a["name"] == "last_modified") == "int64 option"
    with pytest.raises(ValueError, match="mode"):
        list(ocaml.metadata_accessors(fields[1:]))


def test_dotnet_write_checksum_abi():
    write = next(s for s in core_options.parse(TYPES / "options.rs") if s.name == "WriteOptions")
    parts = dotnet.options_class(write, "write")["parts"]
    assert [p["name"] for p in parts[-5:]] == [
        "chunk",
        "checksum_kind",
        "checksum_algorithm",
        "checksum_value",
        "checksum_len",
    ]
    write.unmirrored.clear()
    with pytest.raises(ValueError, match="WriteOptions::checksum"):
        dotnet.options_class(write, "write")


def test_dotnet_metadata_rebuild():
    fields = [dotnet.metadata_accessor(a) for a in metadata.parse_accessors(TYPES / "metadata.rs")]
    setters = metadata.parse_builder_setters(TYPES / "metadata.rs")
    dotnet.validate_metadata_rebuild(fields, setters)
    with pytest.raises(ValueError, match="mode"):
        dotnet.validate_metadata_rebuild(fields[1:], setters)
    fields.append(dotnet.metadata_accessor(metadata.MetadataAccessor("future_field", "Option<&str>", "")))
    with pytest.raises(ValueError, match="future_field.*setter"):
        dotnet.validate_metadata_rebuild(fields, setters)
    with pytest.raises(ValueError, match="checksum changed"):
        dotnet.metadata_accessor(metadata.MetadataAccessor("checksum", "Option<&str>", ""))


def test_dotnet_options_doc():
    ctx = dotnet.DocContext([core_options.OptionField("if_match", core_options.OptionKind.OPTION_STRING, [])])
    assert (
        ctx.inline("[`crate::Capability::read_with_if_match`]") == '<see cref="Capability.ReadWithIfMatch"/>'
    )
    assert (
        ctx.inline("[`crate::ErrorKind::ConditionNotMatch`]") == '<see cref="ErrorCode.ConditionNotMatch"/>'
    )
    assert (
        ctx.inline("`if_match`, `false`, `a<b`")
        == '<see cref="IfMatch"/>, <see langword="false"/>, <c>a&lt;b</c>'
    )
    assert (
        ctx.inline("[the spec][crate::docs::x] and [`crate::Reader::fetch`]")
        == "the spec and <c>Reader::fetch</c>"
    )
    assert (
        ctx.inline("[MDN](https://example.com/a?b&c)")
        == '<see href="https://example.com/a?b&amp;c">MDN</see>'
    )
    assert dotnet.capability_refs(
        [
            "[`crate::Capability::copy_can_multi`]",
            "crate::Capability::copy_multi_min_size and crate::Capability::copy_can_multi",
        ]
    ) == ["Capability.CopyCanMulti", "Capability.CopyMultiMinSize"]


def test_dotnet_service_docs(monkeypatch):
    monkeypatch.chdir(ROOT)
    out = generate.Output.check()
    generate.run("cs", out)
    directory = Path("bindings/dotnet/OpenDAL/ServiceConfig")
    redis = out.files[directory / "RedisServiceConfig.cs"]
    assert 'can briefly return <see cref="ErrorCode.NotFound"/>' in redis and "ErrorKind::" not in redis
    hdfs = out.files[directory / "HdfsNativeServiceConfig.cs"]
    assert 'through <see cref="Operator"/>, fails with <see cref="ErrorCode.ConfigInvalid"/>' in hdfs
    assert "Operator::new" not in hdfs and "`ConfigInvalid`" not in hdfs
    assert "HfBuilder::" not in out.files[directory / "HuggingfaceServiceConfig.cs"]
    assert (
        dotnet.service_config_doc("Builder::build will return error if not set.", [])
        == "Building the operator will return error if not set."
    )
    assert (
        "[`moka::future::CacheBuilder::max_capacity`](https://docs.rs/moka/latest/moka/future/struct.CacheBuilder.html#method.max_capacity)"
        in out.files[directory / "MokaServiceConfig.cs"]
    )


def test_docs_minimal_and_full_examples():
    minimal, full = docs.render_examples("go", "aliyun-drive", [], [])
    assert (
        minimal
        == full
        == 'import opendal "github.com/apache/opendal/bindings/go"\n\noperator, err := opendal.NewOperator("aliyun-drive", opendal.OperatorOptions{\n})'
    )
    field = Config("account_id", ConfigType.STRING, True, example="example-account", minimal=True)
    minimal, full = docs.render_examples("rust", "r2", [field], ["General"])
    for example in (minimal, full):
        assert '    ("account_id".to_string(), "example-account".to_string()),' in example.splitlines()
    field = Config("prefix", ConfigType.STRING, False, default_value="a#{b}")
    _, full = docs.render_examples("ruby", "demo", [field], ["General"])
    assert r'  "prefix" => "a\#{b}",' in full.splitlines()


@pytest.mark.parametrize(
    ("binding", "pattern"),
    [
        ("rust", '    // ("options".to_string(), %.to_string()),'),
        ("java", '// config.put("options", %);'),
        ("python", "    # options=%,"),
        ("nodejs", "  // options: %,"),
        ("go", '\t// "options": %,'),
        ("c", '// opendal_operator_options_set(options, "options", %);'),
        ("cpp", '    // {"options", %},'),
        ("ruby", '  # "options" => %,'),
    ],
)
def test_map_options_are_json_strings(binding, pattern):
    field = Config("options", ConfigType.HASH_MAP, True)
    _, full = docs.render_examples(binding, "demo", [field], ["General"])
    literal = json.dumps('{"key":"value"}')
    assert pattern.replace("%", literal) in full.splitlines()


def test_s3_providers():
    providers = docs.parse_s3_compatible_providers(ROOT / "rust/services/s3/src/compatible_services.md")
    assert len(providers["regional"]) == 12
    assert len(providers["protocol"]) == 6
    assert "oss" in {p["provider"] for p in providers["regional"]}
    assert "minio" in {p["provider"] for p in providers["protocol"]}


def test_website_capabilities(monkeypatch):
    monkeypatch.chdir(ROOT)
    out = generate.Output.check()
    generate.run("docs", out)
    data = json.loads(out.files[Path("website/data/capabilities.json")])
    services = {s["scheme"]: s for s in data["services"]}
    configs = json.loads(out.files[Path("website/data/services.json")])
    assert set(services) == {s["scheme"] for s in configs["services"]}
    manifest = capability.parse_core_manifest(TYPES / "capability.rs")
    assert len(data["fields"]) == len(manifest.fields) + len(manifest.hints)
    assert all("::" not in f["doc"] for f in data["fields"])
    assert services["hf"]["limits"]["delete_max_size"] == {
        "display": "100",
        "condition": "Buckets only. Git-backed repositories delete each path individually.",
    }
    s3 = services["s3"]["native"]
    for field in ("read", "shared", "create_dir"):
        assert s3[field] is True
    for field in ("stat_with_version", "read_with_version", "delete_with_version"):
        assert s3[field] == "General-purpose S3 buckets except Garage"
    assert s3["copy_with_source_version"] == "Standard S3 buckets (not S3 Express One Zone)"
    assert s3["write_can_append"] == "When `provider` is not `ceph-rgw`"
    assert (
        s3["write_can_copy_from"] == "When `checksum_algorithm` is not set and `provider` is not `ceph-rgw`"
    )
    assert (
        s3["write_with_checksum"]
        == "General-purpose S3 buckets without a provider, Ceph RGW, Garage, MinIO, RustFS, SeaweedFS, Swift S3 API, or signed non-append CRC32C writes to S3 Express One Zone directory buckets"
    )
    assert s3["file_and_dir_coexist"] == "General-purpose S3 buckets except MinIO and SeaweedFS"
    for scheme in ("r2", "oci", "supabase"):
        native = services[scheme]["native"]
        assert native["write_can_append"] is True
        assert native["write_can_copy_from"] == "When `checksum_algorithm` is not set"
        assert "write_with_checksum" not in native and "list_with_resume_token" not in native
        assert native["file_and_dir_coexist"] is True
    for field, value in [
        ("write_multi_min_size", "5 MiB"),
        ("write_multi_max_size", "5 GiB"),
        ("write_total_max_size", "50,000 GiB"),
        ("delete_max_size", "1,000"),
    ]:
        assert services["s3"]["limits"][field] == {"display": value}
    fs = services["fs"]["native"]
    for flag in ("create_dir", "dir_stat", "write_with_if_not_exists"):
        assert fs[flag] is True
    assert "file_and_dir_coexist" not in fs
    assert fs["write_can_append"] == "When `direct_io` is disabled"
    assert fs["write_with_user_metadata"] == "Unix only"
    assert fs["rename_with_if_not_exists"] == "Linux only"
    gcs = services["gcs"]["native"]
    for flag in ("restore", "restore_with_version", "restore_with_if_not_exists"):
        assert (
            gcs[flag]
            == "Requires the default endpoint (`https://storage.googleapis.com`) with `skip_signature` and `allow_anonymous` disabled"
        )
    assert (
        gcs["list_with_deleted"]
        == "Requires a bucket with a soft-delete policy at the default endpoint (`https://storage.googleapis.com`) with `skip_signature` and `allow_anonymous` disabled. Entries requiring a hierarchical namespace restore token are unsupported"
    )
    assert services["gcs"]["limits"]["copy_multi_max_size"] == {"display": "~8 EiB"}
    assert services["onedrive"]["limits"]["write_total_max_size"] == {"display": "250 GiB"}
    azure = services["azblob"]["native"]
    assert "service principal" in azure["presign_read"]
    assert "service principal" in azure["presign"] and "account_key" in azure["presign"]
    for flag in ("presign_stat", "presign_write"):
        assert (
            azure[flag]
            == "Requires `sas_token` or a host-style endpoint with `account_key` (and `account_name`), with `skip_signature` disabled"
        )


@pytest.mark.parametrize(
    ("expr", "error"),
    [
        ("base_cap.with_read(true)", r"backend.rs:1: expected Capability::new"),
        ("Capability::new()\n.with_read(can_read())", "backend.rs:2: unsupported capability boolean"),
        ("Capability::new().with_presign(true)", "cannot set derived"),
        ("Capability::new().with_read(true).with_read(true)", "expected one call"),
        ("Capability::new().with_unknown(true)", "unknown Capability field"),
        (
            "Capability::new().with_delete_max_size(repo.is_git().then_some(100))",
            "unsupported capability limit",
        ),
        ("Capability::new().with_delete_max_size(Some(LIMIT as u64))", "ambiguous integer constant"),
        ("Capability::new().with_delete_max_size(Some(usize::MAX))", "platform-independent limit"),
        ("Capability::new().with_delete_max_size(Some(u64::MAX + 1))", "overflow"),
        ("Capability::new().with_delete_max_size(Some(LOOP))", "cyclic integer constant"),
    ],
)
def test_reject_invalid_capabilities(expr, error):
    path = Path("rust/services/hf/src/backend.rs")
    root = rust.parse_source(
        f"const CAP: Capability = {expr}; const LIMIT: usize=10; const LIMIT: u64=20; const LOOP: u64=LOOP;".encode(),
        str(path),
    )
    constants = {}
    caps.collect_constants(path, root, constants)
    fields = {f.name: f for f in capability.parse_core_manifest(TYPES / "capability.rs").fields}
    with pytest.raises(ValueError, match=error):
        caps.parse_declaration(
            "hf", path, root.named_children[0].child_by_field_name("value"), "Capability", fields, constants
        )
