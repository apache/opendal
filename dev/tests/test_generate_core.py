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

from pathlib import Path

import pytest

from odev.generate import capability, checksum, core_options, metadata, parser, rustdoc
from odev.generate.capability import ManifestKind
from odev.generate.core_options import OptionKind
from odev.generate.metadata import MetadataKind
from odev.generate.output import Output
from odev.generate.parser import AttrDeprecated, Config, ConfigType

ROOT = Path(__file__).resolve().parents[2]
TYPES = ROOT / "rust/core/src/types"


def test_core_capability_manifest():
    source = TYPES / "capability.rs"
    manifest = capability.parse_manifest(source)
    fields = {e.name: e for e in manifest.fields}
    stat = fields["stat"]
    assert (stat.domain, stat.kind, stat.index) == ("stat", ManifestKind.BIT, 0)
    assert stat.doc
    limit = fields["copy_multi_max_size"]
    assert (limit.domain, limit.kind, limit.index) == ("copy", ManifestKind.LIMIT, 4)
    presign = fields["presign"]
    assert (presign.kind, presign.index) == (ManifestKind.DERIVED, 114)
    assert presign.inputs == ["presign_read", "presign_stat", "presign_write", "presign_delete"]
    shared = manifest.hints[0]
    assert (shared.name, shared.kind, shared.index) == ("shared", ManifestKind.BIT, 0)
    core = capability.parse_core_manifest(source)
    assert {e.name for e in core.fields} - fields.keys() == {
        "list_with_resume_token",
        "write_with_resume_token",
    }


@pytest.mark.parametrize(
    ("before", "after", "error"),
    [
        ("without_stat", "clear_stat", "domain mask"),
        ("0..12", "0..12,13", "single bit range"),
        ("0: stat, with_stat;", "0: stat, with_read;", "expected with_stat"),
        ("4: copy_multi_max_size", "256: copy_multi_max_size", "out of range"),
    ],
)
def test_manifest_rejects_invalid_declarations(tmp_path, before, after, error):
    source = (TYPES / "capability.rs").read_text()
    path = tmp_path / "capability.rs"
    path.write_text(source.replace(before, after))
    with pytest.raises(ValueError, match=error):
        capability.parse_manifest(path)


def test_manifest_doc_attributes(tmp_path):
    path = tmp_path / "capability.rs"
    path.write_text("""
        capability_manifest! {
            domains {
                #[doc = "Clear reads."]
                without_read(0..1) {
                    bits {
                        /// First.
                        #[doc = "Second."]
                        0: read, with_read;
                    }
                }
            }
            dir(1..2) {}
            derived {}
            hints {}
        }
    """)
    assert capability.parse(path) == [capability.CapabilityField("read", True, "First. Second.")]


def test_core_checksum():
    parsed = checksum.parse(TYPES / "checksum.rs")
    assert [name for name, _ in parsed.fields] == ["algo", "value"]
    assert parsed.doc[0] == "A full-file checksum: one algorithm and its raw digest bytes."
    assert "use opendal_core" not in "\n".join(parsed.doc)


@pytest.mark.parametrize(
    ("before", "after", "error"),
    [
        ("Crc64Ecma,", "Crc64Ecma, Blake3,", "ChecksumAlgo::Blake3.*CHECKSUM_ALGORITHMS"),
        (
            "Expected(Checksum),",
            "Expected(Checksum), Strict(Checksum),",
            "WriteChecksum::Strict.*WRITE_CHECKSUMS",
        ),
        ("Md5,", "", "CHECKSUM_ALGORITHMS lists ChecksumAlgo::Md5"),
        ("Fast,", "", "WRITE_CHECKSUMS lists WriteChecksum::Fast"),
        ("pub enum WriteChecksum", "pub enum WriteIntent", "no enum .*WriteChecksum"),
    ],
)
def test_checksum_drift(before, after, error):
    source = (TYPES / "checksum.rs").read_text()
    with pytest.raises(ValueError, match=error):
        checksum.check_checksum_variants(source.replace(before, after, 1))


def test_core_options():
    structs = {s.name: s for s in core_options.parse(TYPES / "options.rs")}
    assert {
        "ReadOptions",
        "WriteOptions",
        "StatOptions",
        "ListOptions",
        "DeleteOptions",
        "CopyOptions",
        "RenameOptions",
    } <= structs.keys()
    read = {f.name: f.kind for f in structs["ReadOptions"].fields}
    assert read["range"] == OptionKind.BYTES_RANGE
    assert read["version"] == OptionKind.OPTION_STRING
    assert read["if_modified_since"] == OptionKind.OPTION_TIMESTAMP
    assert read["content_length_hint"] == OptionKind.OPTION_U64
    assert read["concurrent"] == OptionKind.USIZE
    assert read["chunk"] == OptionKind.OPTION_USIZE
    assert any(f.name == "gap" and f.kind == OptionKind.USIZE for f in structs["FetchOptions"].fields)
    write = structs["WriteOptions"]
    fields = {f.name: f.kind for f in write.fields}
    assert fields["append"] == OptionKind.BOOL
    assert fields["expires"] == OptionKind.OPTION_DURATION
    assert fields["user_metadata"] == OptionKind.OPTION_STRING_MAP
    assert fields["if_not_changed"] == OptionKind.OPTION_METADATA
    assert write.fields[0].doc and "checksum" not in fields
    assert {s.name for s in structs.values() if s.has_unmirrored_fields} == {"WriteOptions"}
    assert [f.name for f in write.unmirrored] == ["checksum"]
    assert write.unmirrored[0].doc
    for name in ("WriteOptions", "ListOptions"):
        assert all(f.name != "resume_token" for f in structs[name].fields)


def test_option_docs_and_unknown_type(tmp_path):
    path = tmp_path / "options.rs"
    path.write_text("""
        /// Struct doc.
        ///
        /// - Item
        ///   continuation
        ///   - Nested
        ///     * Deeper
        ///     Indented prose.
        pub struct WriteOptions {
            /// - Field
            ///   - Nested
            pub flag: bool,
        }
        pub(crate) struct PrivateOptions { field: Mystery }
    """)
    [options] = core_options.parse(path)
    assert options.doc == [
        "Struct doc.",
        "",
        "- Item",
        "continuation",
        "  - Nested",
        "    * Deeper",
        "Indented prose.",
    ]
    assert options.fields[0].doc == ["- Field", "  - Nested"]
    assert not options.has_unmirrored_fields
    path.write_text("pub struct NewOptions { field: Mystery }")
    with pytest.raises(ValueError, match="NewOptions::field.*unsupported type"):
        core_options.parse(path)


def test_metadata_surface():
    path = TYPES / "metadata.rs"
    fields = {f.name: f for f in metadata.parse(path)}
    assert next(iter(fields)) == "mode" and next(reversed(fields)) == "user_metadata"
    assert fields.keys().isdisjoint({"is_file", "is_dir", "into_builder", "checksum"})
    assert fields["is_current"].kind == MetadataKind.OPTION_BOOL
    assert "None" not in fields["is_current"].doc
    assert fields["etag"].kind == MetadataKind.OPTION_STR
    assert "checksum" in {a.name for a in metadata.parse_accessors(path)}
    setters = set(metadata.parse_builder_setters(path))
    assert {"etag", "last_modified"} <= setters
    assert setters.isdisjoint({"build", "file"})


def test_facade_features_leave_locks_untouched(tmp_path):
    binding = tmp_path / "binding"
    facade = tmp_path / "opendal"
    for directory in (binding, facade):
        (directory / "src").mkdir(parents=True)
        (directory / "src/lib.rs").touch()
    (binding / "Cargo.toml").write_text("""
        [package]
        name="binding"
        version="1.0.0"
        [features]
        platform=["opendal/bundle"]
        [dependencies]
        opendal={path="../opendal"}
    """)
    out = Output.check()
    lock = binding / "Cargo.lock"
    for feature, previous in [
        ("services-fs", None),
        ("services-s3", "version = 4\n[[package]]\nname='binding'\nversion='0.1.0'\n"),
    ]:
        (facade / "Cargo.toml").write_text(f"""
            [package]
            name="opendal"
            version="1.0.0"
            [features]
            bundle=["{feature}"]
            {feature}=[]
        """)
        if previous:
            lock.write_text(previous)
        assert feature in out.facade_features(binding, "platform")
        assert (lock.read_text() if lock.exists() else None) == previous
    lock.write_text("invalid lockfile")
    with pytest.raises(ValueError, match="Cargo.lock"):
        out.facade_features(binding, "platform")
    assert lock.read_text() == "invalid lockfile"


def test_service_configs(tmp_path):
    source = tmp_path / "demo/src"
    source.mkdir(parents=True)
    (source / "config.rs").write_text("""
        use crate::Region;
        pub struct DemoConfig {
            /// Bucket.
            ///
            /// Required.
            /// <!-- @group General -->
            /// @default my-bucket
            /// @example example-bucket
            /// @minimal true
            /// @required true
            pub bucket: Option<String>,
            #[serde(default, with="serde_option_duration")]
            pub ttl: Option<SignedDuration>,
            #[deprecated(since="1",note="Use the new setting")]
            pub region: Region,
            active: bool,
            root: String,
        }
    """)
    (source / "other_name_config.rs").write_text("struct ExtraConfig;")
    services = parser.parse(tmp_path)
    assert services["other-name"] == parser.Service(source, [])
    assert services["demo"].config == [
        Config(
            "bucket",
            ConfigType.STRING,
            False,
            None,
            "Bucket.\n\nRequired.",
            "General",
            "my-bucket",
            "example-bucket",
            True,
        ),
        Config("ttl", ConfigType.DURATION, True),
        Config("region", ConfigType.STRING, False, AttrDeprecated("1", "Use the new setting")),
        Config("active", ConfigType.BOOL, True),
        Config("root", ConfigType.STRING, False),
    ]
    sorted_configs = parser.sorted_services(services, lambda name: name == "demo")
    assert list(sorted_configs) == ["demo"]
    assert sorted_configs["demo"].config[0].name == "active" and services["demo"].config[0].name == "bucket"
    (source / "demo_config.rs").write_text("struct DuplicateConfig;")
    with pytest.raises(ValueError, match="duplicate config for service demo"):
        parser.parse(tmp_path)


@pytest.mark.parametrize(
    ("field", "error"),
    [
        ("unknown: Unknown", "unsupported config type Unknown"),
        ('#[deprecated(since="1")] #[deprecated(note="x")] field:String', "only one deprecated"),
    ],
)
def test_bad_config(tmp_path, field, error):
    (tmp_path / "demo").mkdir()
    (tmp_path / "demo/config.rs").write_text("struct DemoConfig {" + field + "}")
    with pytest.raises(ValueError, match=error):
        parser.parse(tmp_path)


def test_service_features():
    services = parser.parse(ROOT / "rust/services")
    for scheme in ("s3", "r2", "oci", "supabase"):
        assert scheme in services and parser.service_feature(scheme) == "services-s3"
    assert services.keys().isdisjoint({"minio", "ceph-rgw"})
    assert parser.service_feature("mini_moka") == "services-mini-moka"
    assert parser.service_feature("memory") is None


@pytest.mark.parametrize(
    ("source", "expected"),
    [
        (
            "See [`start_after`](crate::ListOptions::start_after",
            "See `startAfter`(crate::ListOptions::start_after",
        ),
        ("See [`start_after`", "See [`startAfter`"),
        ("Use `start_after` or `start_after", "Use `startAfter` or `start_after"),
        ("Use [`start_after`][crate::Options::x] and [`start_after`].", "Use `startAfter` and `startAfter`."),
        ("See [the guide](crate::docs::x) and [spec][crate::X].", "See the guide and spec."),
        ("[a][b] [label][two words] [a] b][c]", "[a][b] [label][two words] [a] b][c]"),
    ],
)
def test_code_spans(source, expected):
    assert rustdoc.rewrite_code_spans(source, {"start_after": "startAfter"}.get) == expected


def test_service_docs():
    assert {"ConfigInvalid", "NotFound", "ChecksumMismatch"} <= set(
        rustdoc.error_kind_variants(TYPES / "error.rs")
    )
    line = "Keep [rfc](https://example.com), [`code`], [x] and `v[0]`."
    assert rustdoc.strip_rust_path_links(line) == line
    assert (
        rustdoc.drop_rust_builder_sentences("Keep this. See [`HfBuilder::x`]. Keep tail.\nHfBuilder::x")
        == "Keep this. Keep tail."
    )
    doc = "See [some `code`](https://docs.rs/a?a=1&b=2), [spec][crate::X] and [`Operator::new`]."
    assert (
        rustdoc.rewrite_service_doc(doc, lambda s: s.replace("&", "&amp;"), {"Operator::new": "Operator"}.get)
        == "See [some `code`](https://docs.rs/a?a=1&amp;b=2), spec and Operator."
    )
