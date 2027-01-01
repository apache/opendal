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
from contextlib import chdir
from dataclasses import replace
from pathlib import Path

import pytest

from odev.generate import c, c_options, capability, checksum, core_options, cpp, java, metadata, parser
from odev.generate.core_options import OptionField, OptionKind, UnmirroredField
from odev.generate.metadata import MetadataAccessor
from odev.generate.output import Output
from odev.generate.parser import Config, ConfigType

ROOT = Path(__file__).resolve().parents[2]
TYPES = ROOT / "rust/core/src/types"


@pytest.fixture
def options():
    return {item.name: item for item in core_options.parse(TYPES / "options.rs")}


@pytest.fixture
def c_docs():
    codes = c_options.error_codes(
        (ROOT / "bindings/c/src/error.rs").read_text(encoding="utf-8"),
        (ROOT / "bindings/go/error.go").read_text(encoding="utf-8"),
    )
    return c_options.Docs({f.name: f.is_bool for f in capability.parse(TYPES / "capability.rs")}, codes)


@pytest.fixture
def cpp_names(monkeypatch):
    monkeypatch.chdir(ROOT)
    return cpp.CppNames.parse(capability.parse_manifest(TYPES / "capability.rs").fields)


@pytest.fixture(scope="module")
def generated():
    out = Output.check()
    with chdir(ROOT):
        c.generate(out)
        cpp.generate(out)
        services = parser.parse(Path("rust/core/src/services")) | parser.parse(Path("rust/services"))
        java.generate(out, services)
    return out.files


def test_generated_bindings_match_repository(generated):
    expected = {Path("bindings/cpp/src/utils/options_converter.hpp")}
    for name in ("capability", "metadata", "options"):
        expected.update(
            [
                Path(f"bindings/c/src/{name}.rs"),
                Path(f"bindings/go/{name}.go"),
                Path(f"bindings/cpp/include/{name}.hpp"),
                Path(f"bindings/cpp/src/{name}.rs"),
                Path(f"bindings/cpp/src/utils/{name}_converter.cpp"),
                Path(f"bindings/java/src/{name}.rs"),
            ]
        )
    expected.update(
        Path(f"bindings/swift/OpenDAL/Sources/OpenDAL/{name}.swift")
        for name in (
            "Capability",
            "ListOptions",
            "StatOptions",
            "ReadOptions",
            "PresignReadOptions",
            "ReaderOptions",
            "DeleteOptions",
        )
    )
    expected.update(
        Path(f"bindings/java/src/main/java/org/apache/opendal/{name}.java")
        for name in (
            "ServiceConfig",
            "Capability",
            "Hints",
            "Metadata",
            "WriteChecksum",
            "ComposeOptions",
            "ComposeSourceOptions",
            "CopyOptions",
            "DeleteOptions",
            "ListOptions",
            "ReadOptions",
            "ReaderOptions",
            "RenameOptions",
            "RestoreOptions",
            "StatOptions",
            "WriteOptions",
        )
    )
    assert generated.keys() == expected
    for path, content in generated.items():
        assert content.encode() == (ROOT / path).read_bytes(), path


def test_c_go_docs_name_released_api(generated):
    header = (ROOT / "bindings/c/include/opendal.h").read_text(encoding="utf-8")
    header = re.sub(r"/\*.*?\*/|//[^\n]*", "", header, flags=re.DOTALL)
    codes = header.split("typedef enum opendal_code {")[1].split("}")[0]
    capabilities = header.split("typedef struct opendal_capability {")[1].split("}")[0]
    c_docs = re.findall(r"^\s*/// ?(.*)$", generated[Path("bindings/c/src/options.rs")], re.MULTILINE)
    assert max(len(line.encode()) for line in c_docs) <= 97
    for span in set(re.findall(r"`([^`\n]+)`", "\n".join(c_docs))):
        assert "::" not in span
        if span.startswith(("OPENDAL_SEEK_", "OPENDAL_CAP_")):
            assert f"#define {span} " in header
        elif span.startswith("OPENDAL_"):
            assert re.search(rf"\b{span}\b", codes)
        elif span.startswith("opendal_capability."):
            assert f" {span.split('.')[1]};" in capabilities
        elif span.endswith("()"):
            assert span[:-1] in header

    go = generated[Path("bindings/go/options.go")]
    sources = "\n".join(
        p.read_text(encoding="utf-8")
        for p in (ROOT / "bindings/go").glob("*.go")
        if not p.name.endswith("_test.go")
    )
    methods = set(re.findall(r"^func \(\w+ \*?(\w+)\) (\w+)\(", sources, re.MULTILINE))
    released = {key for spec in c_options.RELEASED_OPTIONS for key, _, _ in spec.fields}
    comments = "\n".join(line for line in go.splitlines() if line.lstrip().startswith("//"))
    option_fields = tuple(f"{name}." for name in c_options.GO_STRUCT_OPTIONS)
    for span in set(re.findall(r"`([^`\n]+)`", comments)):
        assert "::" not in span and span not in released
        if span.startswith(option_fields):
            struct, field = span.split(".")
            fields = go.split(f"type {struct} struct {{", 1)[1].split("\n}", 1)[0]
            assert re.search(rf"^\t{re.escape(field)} ", fields, re.MULTILINE)
        elif re.fullmatch(r"[A-Z]\w+\.\w+", span):
            assert tuple(span.split(".")) in methods
        elif re.fullmatch(r"Code\w+", span):
            assert re.search(rf"^\s*{span}(?: ErrorCode.*)?$", sources, re.MULTILINE)
        elif re.fullmatch(r"\w+With\w+", span):
            assert f"func {span}(" in go
    assert ("Error", "Code") in methods


def test_cpp_docs_name_public_members(generated):
    header = generated[Path("bindings/cpp/include/options.hpp")]
    capabilities = generated[Path("bindings/cpp/include/capability.hpp")]
    for member in set(re.findall(r"`opendal::Capability::(\w+)`", header)):
        assert re.search(rf"^  (?:bool|std::uint64_t) {member}\{{", capabilities, re.MULTILINE)
    for factory in set(re.findall(r"`ReadRange::(\w+)", header)):
        assert f"static ReadRange {factory}(" in header
    source = (ROOT / "bindings/cpp/include/opendal.hpp").read_text(encoding="utf-8")
    source = re.sub(r"/\*.*?\*/|//[^\n]*", "", source, flags=re.DOTALL)
    classes = dict(re.findall(r"\nclass (\w+) \{(.*?)\n *private:", source, re.DOTALL))
    methods = set(re.findall(r"`opendal::(Operator|Reader|Writer|Deleter)::(\w+)`", header))
    assert methods
    for owner, method in methods:
        assert f" {method}(" in classes[owner]
    for method, option in [
        ("Read", "ReadOptions"),
        ("GetReader", "ReaderOptions"),
        ("Write", "WriteOptions"),
        ("GetWriter", "WriteOptions"),
        ("Copy", "CopyOptions"),
        ("Compose", "ComposeOptions"),
        ("ComposeSources", "ComposeOptions"),
        ("Rename", "RenameOptions"),
        ("GetDeleter", "DeleterOptions"),
        ("Restore", "RestoreOptions"),
    ]:
        assert re.search(rf" {method}\([^)]*const {option} &options\);", classes["Operator"])


def test_go_initialisms_and_error_code_order():
    assert c.go_name("content_md5", exported=False) == "contentMD5"
    assert c.go_name("etag", exported=False) == "etag"
    assert c.go_name("etag", exported=True) == "ETag"
    source = """pub enum opendal_code {
    /// First code.
    OPENDAL_A,
    OPENDAL_B,
}
core::ErrorKind::Beta => opendal_code::OPENDAL_B,
core::ErrorKind::Unsupported => opendal_code::OPENDAL_A,
"""
    go = "const (\n// first code\nCodeA ErrorCode = iota\nCodeB\n)"
    assert c_options.error_codes(source, go) == {
        "Beta": ("OPENDAL_B", "CodeB"),
        "Unsupported": ("OPENDAL_A", "CodeA"),
    }
    with pytest.raises(ValueError, match="2 variants but Go ErrorCode has 1"):
        c_options.error_codes(source, go.replace("CodeB", ""))
    with pytest.raises(ValueError, match="no variant OPENDAL_X"):
        c_options.error_codes(source.replace("::OPENDAL_B", "::OPENDAL_X"), go)
    with pytest.raises(ValueError, match="maps no core ErrorKind"):
        c_options.error_codes(source.replace("Unsupported", "Other"), go)


def test_c_go_documentation(c_docs):
    spec = next(s for s in c_options.RELEASED_OPTIONS if s.core == "ListOptions")
    lines = [
        "## Pagination",
        "- Use [`Self::start_after`] with",
        "[`Capability::list_with_recursive`](crate::Capability::list_with_recursive).",
        "  - Fails with",
        "[`crate::ErrorKind::Conflict`].",
        "",
        "Unknown `Self::future` and [guide](https://example.org) stay.",
        "See [limits][crate::docs::limits] and `Capability::write_multi_max_size`.",
    ]
    assert c_docs.binding_doc(lines, spec, "C") == [
        "## Pagination",
        "- Use `start_after` with",
        "  `OPENDAL_CAP_LIST_WITH_RECURSIVE`.",
        "  - Fails with",
        "    `OPENDAL_CONFLICT`.",
        "",
        lines[6],
        "See limits and `opendal_capability.write_multi_max_size`.",
    ]
    assert c_docs.binding_doc(lines, spec, "Go") == [
        "# Pagination",
        "  - Use `ListWithStartAfter` with",
        "    `Capability.ListWithRecursive`.",
        "  - Fails with",
        "    an `*Error` whose `Code()` is `CodeConflict`.",
        "",
        lines[6],
        "See limits and `Capability.WriteMultiMaxSize`.",
    ]
    assert c_docs.binding_doc(["  - " + " ".join(["word"] * 20)], spec, "C") == [
        "  - " + " ".join(["word"] * 15),
        "    " + " ".join(["word"] * 5),
    ]
    assert c_options.wrap("a" * 74 + " `a b c`") == ["a" * 74, "`a b c`"]


@pytest.mark.parametrize(
    ("change", "error"),
    [
        ({"fields": [("missing", "bool", "missing")]}, "missing released C field missing"),
        ({"fields": [("limit", "bool", "limit")]}, "released C setter needs bool"),
        ({"binding_note": "Only `recursive`."}, "does not name its field limit"),
        ({"docs": {"hidden": ["Unknown"]}}, "does not release"),
        ({"docs": {"limit": ["unsafe */"]}}, "would break a C comment"),
        ({"docs": {"limit": ["unsafe /*"]}}, "would break a C comment"),
        ({"rewrites": [("stale text", "", "")]}, "review its C and Go rewrite"),
    ],
)
def test_c_rejects_setter_and_doc_drift(options, c_docs, change, error):
    spec = next(s for s in c_options.RELEASED_OPTIONS if s.core == "ListOptions")
    with pytest.raises(ValueError, match=error):
        c_options.options_model(options[spec.core], replace(spec, **change), c_docs)


def test_c_range_docs_and_unreleased_fields(options, c_docs):
    spec = next(s for s in c_options.RELEASED_OPTIONS if s.core == "ReadOptions")
    core = options[spec.core]
    baseline = c_options.options_model(core, spec, c_docs)
    core.fields.append(OptionField("future", OptionKind.BOOL, ["Future option."]))
    assert c_options.options_model(core, spec, c_docs) == baseline
    with pytest.raises(ValueError, match="needs docs for offset and length"):
        c_options.options_model(core, replace(spec, docs={}), c_docs)
    for key in ("range", "future"):
        source = next(f.doc[0] for f in core.fields if f.name == key)
        with pytest.raises(ValueError, match="review its C and Go rewrite"):
            c_options.options_model(core, replace(spec, rewrites=[(source, "", "")]), c_docs)


@pytest.mark.parametrize("name", ["content_disposition", "content_encoding", "cache_control"])
def test_copy_header_setters_require_optional_strings(options, c_docs, name):
    spec = next(s for s in c_options.RELEASED_OPTIONS if s.core == "CopyOptions")
    core = options[spec.core]
    field = next(f for f in core.fields if f.name == name)
    field.kind = OptionKind.OPTION_STRING_MAP
    with pytest.raises(ValueError, match=f"field {name} has kind .*released C setter needs"):
        c_options.options_model(core, spec, c_docs)
    core.fields.remove(field)
    with pytest.raises(ValueError, match=f"missing released C field {name}"):
        c_options.options_model(core, spec, c_docs)


def test_c_go_docs_follow_core_and_preserve_lifetimes(options, c_docs):
    spec = next(s for s in c_options.RELEASED_OPTIONS if s.core == "CopyOptions")
    core = options[spec.core]
    next(f for f in core.fields if f.name == "source_version").doc = ["Choose [`Self::source_version`]."]
    model = c_options.options_model(core, spec, c_docs)
    fields = {f["name"]: f for f in model["fields"]}
    assert model["go_doc"][:3] == [
        "CopyOptions configures [Operator.CopyWith] and [Operator.CopierWith].",
        "",
        "A nil string pointer omits the option. An empty string is an explicit value.",
    ]
    assert fields["source_version"]["go_doc"] == ["Choose `CopyOptions.SourceVersion`."]
    assert "A nil value leaves the condition unset." in fields["if_not_changed"]["go_doc"]
    assert "A pointer to zero asserts an empty source." in " ".join(
        fields["source_content_length_hint"]["go_doc"]
    )
    assert {name for name, field in fields.items() if "A value of 0 leaves it unset." in field["go_doc"]} == {
        "concurrent",
        "chunk",
    }
    assert "The setter copies the string before returning." in " ".join(
        fields["source_version"]["setter_doc"]
    )
    assert "caller retains ownership" in " ".join(fields["if_not_changed"]["setter_doc"])
    assert "0 sets an empty map" in " ".join(fields["user_metadata"]["setter_doc"])
    assert "explicit empty set" in " ".join(fields["user_metadata"]["go_doc"])
    assert "multipart copy can succeed" in " ".join(fields["source_content_length_hint"]["go_doc"])


def test_c_go_write_checksum(options, c_docs, monkeypatch):
    spec = next(s for s in c_options.RELEASED_OPTIONS if s.core == "WriteOptions")
    core = options[spec.core]
    model = c_options.options_model(core, spec, c_docs)
    fields = {field["name"]: field for field in model["fields"]}
    assert fields.keys() == {f.name for f in core.fields} | {"checksum"}
    assert fields["checksum"]["go_field_type"] == "*WriteChecksum"
    assert fields["expires"]["go_field_type"] == "*time.Duration"
    for field in fields.values():
        if field["repr"] == "string":
            assert field["go_field_type"] == "*string"
    assert "OPENDAL_CHECKSUM_MISMATCH" in " ".join(fields["checksum"]["setter_doc"])
    assert "CodeChecksumMismatch" in " ".join(fields["checksum"]["go_doc"])
    with pytest.raises(ValueError, match="review unmirrored WriteOptions"):
        c_options.options_model(replace(core, unmirrored=[]), spec, c_docs)
    monkeypatch.setattr(checksum, "WRITE_CHECKSUMS", checksum.WRITE_CHECKSUMS[:-1])
    with pytest.raises(ValueError, match="review write checksum intents"):
        c_options.options_model(core, spec, c_docs)


def test_go_frees_options_on_conversion_errors(monkeypatch):
    monkeypatch.chdir(ROOT)
    spec = c_options.OptionsSpec(
        "WriteOptions",
        [
            ("content_language", "string", "contentLanguage"),
            ("user_metadata", "metadata_pairs", "userMetadata"),
        ],
    )
    monkeypatch.setattr(c_options, "RELEASED_OPTIONS", [spec])
    out = Output.check()
    c.generate(out)
    go = out.files[Path("bindings/go/options.go")]
    assert go.count("cWriteOptionsFree(cOpts)\n\t\t\treturn nil, err") == 1
    assert go.count("cWriteOptionsFree(cOpts)\n\t\t\t\treturn nil, err") == 2


def test_swift_read_and_presign_parameters(options):
    read = options["ReadOptions"]
    direct = {f["name"]: f for f in c.swift_options("ReadOptions", read)["fields"]}
    signed = {f["name"]: f for f in c.swift_options("PresignReadOptions", read)["fields"]}
    assert direct.keys() - signed.keys() == {"chunk", "concurrent", "limit", "contentLengthHint"}
    assert "checksum" not in direct and "checksum" not in signed
    assert signed["range"]["default"] == ".from(0)"
    assert direct["concurrent"]["default"] == "0"
    assert "nearest millisecond" in signed["ifModifiedSince"]["doc"][-1]
    assert "OPENDAL_CONFIG_INVALID" in direct["limit"]["doc"][-1]
    next(f for f in read.fields if f.name == "limit").doc.append("New contract.")
    with pytest.raises(ValueError, match="review the Swift ReadOptions.limit"):
        c.swift_options("ReadOptions", read)


def test_swift_reader_options(options):
    reader = options["ReaderOptions"]
    model = c.swift_options("ReaderOptions", reader)
    fields = {f["name"]: f for f in model["fields"]}
    assert list(fields) == [
        "version",
        "ifMatch",
        "ifNoneMatch",
        "ifVersionMatch",
        "ifVersionNotMatch",
        "ifModifiedSince",
        "ifUnmodifiedSince",
        "contentLengthHint",
        "concurrent",
        "chunk",
        "prefetch",
    ]
    assert fields["ifModifiedSince"]["ty"] == fields["ifUnmodifiedSince"]["ty"] == "Date?"
    assert fields["contentLengthHint"]["ty"] == "UInt64?"
    assert fields["concurrent"]["default"] == fields["prefetch"]["default"] == "0"
    assert fields["chunk"]["default"] == "nil"
    assert "With a positive `chunk` and no `contentLengthHint`" in " ".join(model["doc"])
    assert "Without `chunk`, the reader does not read concurrently." in " ".join(fields["concurrent"]["doc"])
    assert (
        "The stat includes the version and conditions and requires their corresponding stat capabilities."
        in " ".join(fields["chunk"]["doc"])
    )
    assert "`Capability.readWithIfVersionMatch`" in " ".join(fields["ifVersionMatch"]["doc"])
    next(f for f in reader.fields if f.name == "chunk").doc = ["Changed length lookup."]
    with pytest.raises(ValueError, match="review the Swift ReaderOptions documentation"):
        c.swift_options("ReaderOptions", reader)


def test_swift_delete_options(options):
    model = c.swift_options("DeleteOptions", options["DeleteOptions"])
    fields = {f["name"]: f for f in model["fields"]}
    assert [(f["name"], f["ty"], f["default"]) for f in model["fields"]] == [
        ("version", "String?", "nil"),
        ("recursive", "Bool", "false"),
        ("ifMatch", "String?", "nil"),
        ("ifNoneMatch", "String?", "nil"),
        ("ifVersionMatch", "String?", "nil"),
        ("ifVersionNotMatch", "String?", "nil"),
        ("ifNotChanged", "Metadata?", "nil"),
    ]
    assert "`OPENDAL_CONFLICT`" in " ".join(model["doc"])
    assert "`Capability.deleteWithIfVersionMatch`" in " ".join(fields["ifVersionMatch"]["doc"])
    assert (
        "A changed or missing file fails the delete with `OPENDAL_CONDITION_NOT_MATCH`, as does combining this "
        "option with a conflicting `ifMatch` or `ifVersionMatch` value."
        in " ".join(fields["ifNotChanged"]["doc"])
    )


def test_swift_options_follow_core_and_reject_unsupported_fields(options):
    for name in ("ListOptions", "StatOptions"):
        core = options[name]
        assert [f["name"] for f in c.swift_options(name, core)["fields"]] == [
            c.lower_first(c.pascal(f.name)) for f in core.fields
        ]
    core.fields.append(OptionField("expires", OptionKind.OPTION_DURATION, []))
    with pytest.raises(ValueError, match="unsupported Swift option StatOptions.expires"):
        c.swift_options("StatOptions", core)
    with pytest.raises(ValueError, match="unhandled field in WriteOptions"):
        c.swift_options("WriteOptions", options["WriteOptions"])


@pytest.mark.parametrize("order", [cpp.FROZEN_PUBLIC_ORDER, cpp.METADATA_FROZEN_PUBLIC_ORDER])
def test_cpp_public_order_is_independent_of_core(order):
    fields = [{"name": name} for name in reversed(order)]
    assert [f["name"] for f in cpp.public_order(fields, order, "order")] == list(order)
    with pytest.raises(ValueError, match="new core member future"):
        cpp.public_order([*fields, {"name": "future"}], order, "order")
    with pytest.raises(ValueError, match="missing from core"):
        cpp.public_order(fields[1:], order, "order")
    with pytest.raises(ValueError, match="duplicate core member"):
        cpp.public_order([*fields, fields[0]], order, "order")


def test_cpp_doxygen_blocks_and_links(cpp_names):
    lines = [
        "# Flags",
        "- [`Self::recursive`] requires",
        "[`crate::Capability::list_with_recursive`].",
        "  - `Capability::delete`",
        "  - Fails with `ErrorKind::ConditionNotMatch`.",
        "",
        r"Escape @tag and C:\dir\ except in `C:\dir`.",
        "",
        "Ends in \\",
    ]
    assert cpp_names.option_doc_lines(lines) == [
        "# Flags",
        "- `recursive` requires `opendal::Capability::list_with_recursive`.",
        "  - `opendal::Capability::delete_feature`",
        "  - Fails with `ConditionNotMatch`.",
        "",
        r"Escape \@tag and C:\\dir\\ except in `C:\dir`.",
        "",
        "Ends in \\\\<!---->",
    ]
    assert cpp.wrap_doc("words path\\ next", prefix="", limit=11) == ["words", "path\\ next"]
    matched = set()
    assert cpp.rewrite_doc(
        ["one", "two", "", "three", "- four"], [("one two", "ok"), ("three - four", "wrong")], matched
    ) == ["ok", "", "three", "- four"]
    assert matched == {0}


@pytest.mark.parametrize(
    ("change", "error"),
    [
        ({"fields": [("missing", OptionKind.BOOL)]}, "missing from core"),
        ({"fields": [("limit", OptionKind.OPTION_USIZE)] * 2}, "lists ListOptions::limit twice"),
        ({"fields": [("limit", OptionKind.OPTION_U64)]}, "but OPTIONS lists"),
        ({"cpp_doc": ["Use `limit`."]}, "does not name its member"),
        ({"cpp_member_docs": {"hidden": ["Unknown"]}}, "documents no listed member"),
        ({"cpp_member_docs": {"limit": ["See `Self::hidden`."]}}, "which C\\+\\+ does not expose"),
        ({"cpp_rewrites": [("obsolete", "new")]}, "docs no longer contain"),
    ],
)
def test_cpp_rejects_incompatible_specs(options, cpp_names, change, error):
    spec = next(s for s in cpp.OPTIONS if s.name == "ListOptions")
    with pytest.raises(ValueError, match=error):
        cpp.options_model(options[spec.name], replace(spec, **change), cpp_names)


def test_cpp_option_widths_hidden_fields_and_overrides(options, cpp_names):
    spec = next(s for s in cpp.OPTIONS if s.name == "ReadOptions")
    core = options[spec.name]
    core.fields.append(OptionField("future", OptionKind.BOOL, []))
    core.unmirrored.append(UnmirroredField("another", []))
    model = cpp.options_model(core, spec, cpp_names)
    assert set(model["unexposed"]) == {"future", "another", "checksum"}
    members = {f["name"]: f for f in model["members"]}
    assert members["content_length_hint"]["bridge_type"] == "OptionalU64"
    assert members["chunk"]["bridge_type"] == "OptionalUsize"
    assert members["range"]["bridge_type"] == "FfiBytesRange"
    assert members["if_modified_since"]["fallible"]
    assert "std::exception" in " ".join(model["hpp_doc_lines"])
    with pytest.raises(ValueError, match=r"needs a C\+\+ doc"):
        cpp.options_model(core, replace(spec, cpp_member_docs={}), cpp_names)
    with pytest.raises(ValueError, match="bridge cannot carry"):
        cpp.option_member("WriteOptions", "expires", OptionKind.OPTION_DURATION, [], cpp_names)


def test_cpp_read_options_layout_and_docs(options, cpp_names):
    spec = next(s for s in cpp.OPTIONS if s.name == "ReadOptions")
    model = cpp.options_model(options[spec.name], spec, cpp_names)
    members = model["members"]
    assert [m["name"] for m in members] == [
        "range",
        "version",
        "if_match",
        "if_none_match",
        "if_modified_since",
        "if_unmodified_since",
        "content_length_hint",
        "concurrent",
        "chunk",
        "override_content_type",
        "override_cache_control",
        "override_content_disposition",
        "limit",
        "if_version_match",
        "if_version_not_match",
    ]
    assert model["unexposed"] == ["checksum"]
    assert [m["hpp_member"] for m in members[-3:]] == [
        "std::optional<std::uint64_t> limit{};",
        "std::optional<std::string> if_version_match{};",
        "std::optional<std::string> if_version_not_match{};",
    ]
    assert members[-3]["bridge_type"] == "OptionalU64"
    assert (
        "A read with a zero limit or an empty range validates the read options and capabilities"
        in " ".join(model["hpp_doc_lines"])
    )
    docs = {m["name"]: " ".join(m["hpp_doc_lines"]) for m in members}
    assert "past the end of the file fails the read unless `limit` is set" in docs["range"]
    assert (
        "Setting a limit with a positive `chunk` or with `concurrent` greater than one returns `ConfigInvalid`."
        in docs["limit"]
    )
    for name in ("if_version_match", "if_version_not_match"):
        assert f"`opendal::Capability::read_with_{name}`" in docs[name]
    for doc in docs.values():
        assert "presign" not in doc and "copy_from_options" not in doc


def test_cpp_reader_options_layout_and_docs(options, cpp_names):
    spec = next(s for s in cpp.OPTIONS if s.name == "ReaderOptions")
    model = cpp.options_model(options[spec.name], spec, cpp_names)
    members = model["members"]
    assert [m["name"] for m in members] == [
        "version",
        "if_match",
        "if_none_match",
        "if_modified_since",
        "if_unmodified_since",
        "content_length_hint",
        "concurrent",
        "chunk",
        "prefetch",
        "if_version_match",
        "if_version_not_match",
    ]
    assert model["unexposed"] == ["checksum"]
    for member in members[-2:]:
        name = member["name"]
        assert member["hpp_member"] == f"std::optional<std::string> {name}{{}};"
        assert (
            "The operation returns `Unsupported` when the service does not advertise "
            f"`opendal::Capability::read_with_{name}`, or, unless `content_length_hint` is set, "
            f"`opendal::Capability::stat_with_{name}`." in " ".join(member["hpp_doc_lines"])
        )


@pytest.mark.parametrize(
    ("struct", "name"),
    [
        ("ReadOptions", "limit"),
        ("ReadOptions", "if_version_match"),
        ("ReadOptions", "if_version_not_match"),
        ("ReaderOptions", "if_version_match"),
        ("ReaderOptions", "if_version_not_match"),
    ],
)
def test_cpp_read_options_reject_missing_fields(options, cpp_names, struct, name):
    spec = next(s for s in cpp.OPTIONS if s.name == struct)
    core = options[spec.name]
    core.fields = [f for f in core.fields if f.name != name]
    with pytest.raises(ValueError, match=f"{struct}::{name} is missing from core"):
        cpp.options_model(core, spec, cpp_names)


def test_cpp_read_limit_rejects_width_change(options, cpp_names):
    spec = next(s for s in cpp.OPTIONS if s.name == "ReadOptions")
    core = options[spec.name]
    next(f for f in core.fields if f.name == "limit").kind = OptionKind.OPTION_USIZE
    with pytest.raises(
        ValueError, match="ReadOptions::limit has kind Option<usize>, but OPTIONS lists Option<u64>"
    ):
        cpp.options_model(core, spec, cpp_names)


@pytest.mark.parametrize(
    "phrase", ["presigned read requests", "presigning a read", "Writer::copy_from_options"]
)
def test_cpp_read_options_reject_stale_rewrites(options, cpp_names, phrase):
    spec = next(s for s in cpp.OPTIONS if s.name == "ReadOptions")
    core = options[spec.name]
    for field in core.fields:
        field.doc = [line.replace(phrase, "changed") for line in field.doc]
    with pytest.raises(ValueError, match="docs no longer contain") as exc:
        cpp.options_model(core, spec, cpp_names)
    assert phrase in str(exc.value)


def test_cpp_write_options_layout_and_docs(options, cpp_names):
    spec = next(s for s in cpp.OPTIONS if s.name == "WriteOptions")
    model = cpp.options_model(options[spec.name], spec, cpp_names)
    members = model["members"]
    assert [m["name"] for m in members] == [
        "append",
        "cache_control",
        "content_type",
        "content_disposition",
        "content_encoding",
        "user_metadata",
        "if_match",
        "if_none_match",
        "if_not_exists",
        "concurrent",
        "chunk",
        "checksum",
        "content_language",
    ]
    assert model["fallible"]
    assert model["unexposed"] == ["expires", "if_version_match", "if_version_not_match", "if_not_changed"]
    assert [m["hpp_member"] for m in members[-2:]] == [
        "std::optional<WriteChecksum> checksum{};",
        "std::optional<std::string> content_language{};",
    ]
    assert (
        "Call `opendal::Operator::Stat` and read `opendal::Metadata::ContentLanguage()` "
        "to retrieve the stored value. Services can ignore this best-effort option."
        in " ".join(members[-1]["hpp_doc_lines"])
    )


@pytest.mark.parametrize(
    ("change", "error"),
    [
        ("remove", "WriteOptions::content_language is missing from core"),
        ("type", "WriteOptions::content_language has kind bool, but OPTIONS lists Option<String>"),
        ("docs", "docs no longer contain 'A subsequent stat"),
    ],
)
def test_cpp_write_options_reject_content_language_drift(options, cpp_names, change, error):
    spec = next(s for s in cpp.OPTIONS if s.name == "WriteOptions")
    core = options[spec.name]
    field = next(f for f in core.fields if f.name == "content_language")
    if change == "remove":
        core.fields.remove(field)
    elif change == "type":
        field.kind = OptionKind.BOOL
    else:
        field.doc = [line.replace("A subsequent stat", "A later stat") for line in field.doc]
    with pytest.raises(ValueError, match=error):
        cpp.options_model(core, spec, cpp_names)


def test_cpp_copy_options_layout_and_docs(options, cpp_names):
    spec = next(s for s in cpp.OPTIONS if s.name == "CopyOptions")
    model = cpp.options_model(options[spec.name], spec, cpp_names)
    members = model["members"]
    assert [m["hpp_member"] for m in members] == [
        "bool if_not_exists{false};",
        "std::optional<std::string> if_match;",
        "std::optional<std::string> source_version;",
        "std::optional<std::uint64_t> source_content_length_hint;",
        "std::size_t concurrent{0};",
        "std::optional<std::size_t> chunk;",
        "bool replace_metadata{false};",
        "std::optional<std::unordered_map<std::string, std::string>> user_metadata{};",
        "std::optional<std::string> content_type{};",
        "std::optional<std::string> content_language{};",
        "std::optional<std::string> content_disposition{};",
        "std::optional<std::string> content_encoding{};",
        "std::optional<std::string> cache_control{};",
        "std::optional<std::string> if_none_match{};",
        "std::optional<std::string> if_version_match{};",
        "std::optional<std::string> if_version_not_match{};",
        "std::optional<Metadata> if_not_changed{};",
    ]
    assert not model["unexposed"]
    docs = {m["name"]: " ".join(m["hpp_doc_lines"]) for m in members}
    assert (
        "It returns `ConfigInvalid` if any metadata option is supplied while this flag is `false`."
        in docs["replace_metadata"]
    )
    assert (
        "Requires `replace_metadata`. The operation returns `Unsupported` without "
        "`opendal::Capability::copy_with_user_metadata`, even for an empty map." in docs["user_metadata"]
    )

    assert "destination file does not have this ETag" in docs["if_none_match"]
    assert "destination file has this exact version" in docs["if_version_match"]
    assert "destination file does not have this version" in docs["if_version_not_match"]
    for name in ("if_none_match", "if_version_match", "if_version_not_match"):
        assert f"`opendal::Capability::copy_with_{name}`" in docs[name]
    assert (
        "Pass metadata previously returned by OpenDAL for the destination path. "
        "OpenDAL derives a version match when the service supports version "
        "conditions and the metadata contains a version. Otherwise it uses a "
        "non-weak ETag if present." in docs["if_not_changed"]
    )


@pytest.mark.parametrize(
    "name",
    [
        "user_metadata",
        "content_language",
        "if_none_match",
        "if_version_match",
        "if_version_not_match",
        "if_not_changed",
    ],
)
def test_cpp_copy_options_reject_missing_fields(options, cpp_names, name):
    spec = next(s for s in cpp.OPTIONS if s.name == "CopyOptions")
    core = options[spec.name]
    core.fields = [f for f in core.fields if f.name != name]
    with pytest.raises(ValueError, match=f"CopyOptions::{name} is missing from core"):
        cpp.options_model(core, spec, cpp_names)


@pytest.mark.parametrize(
    ("name", "kind", "expected"),
    [
        ("user_metadata", OptionKind.OPTION_STRING, OptionKind.OPTION_STRING_MAP),
        ("content_language", OptionKind.BOOL, OptionKind.OPTION_STRING),
        ("if_none_match", OptionKind.BOOL, OptionKind.OPTION_STRING),
        ("if_version_match", OptionKind.BOOL, OptionKind.OPTION_STRING),
        ("if_version_not_match", OptionKind.BOOL, OptionKind.OPTION_STRING),
        ("if_not_changed", OptionKind.OPTION_STRING, OptionKind.OPTION_METADATA),
    ],
)
def test_cpp_copy_options_reject_type_changes(options, cpp_names, name, kind, expected):
    spec = next(s for s in cpp.OPTIONS if s.name == "CopyOptions")
    core = options[spec.name]
    next(f for f in core.fields if f.name == name).kind = kind
    with pytest.raises(
        ValueError, match=f"CopyOptions::{name} has kind {kind}, but OPTIONS lists {expected}"
    ):
        cpp.options_model(core, spec, cpp_names)


def test_missing_write_checksum(options, cpp_names):
    core = options["WriteOptions"]
    core.unmirrored.clear()
    with pytest.raises(ValueError, match="missing Java unmirrored field checksum"):
        java.select_options_fields(core)
    spec = next(s for s in cpp.OPTIONS if s.name == "WriteOptions")
    with pytest.raises(ValueError, match="missing core WriteOptions::checksum"):
        cpp.options_model(core, spec, cpp_names)


def test_checksum_variants_and_tags(monkeypatch):
    assert cpp.checksum_intents() == {
        "any": {"tag": 0, "variant": "Any"},
        "algorithm": {"tag": 1, "variant": "Algo"},
        "expected": {"tag": 2, "variant": "Expected"},
    }
    spec = java.write_checksum_spec()
    assert spec["write_names"] == [("any", "Any", 0)]
    assert (spec["algorithm_tag"], spec["digest_tag"]) == (1, 2)
    monkeypatch.setattr(
        checksum, "WRITE_CHECKSUMS", (*checksum.WRITE_CHECKSUMS, ("Other", checksum.WriteChecksumForm.DIGEST))
    )
    with pytest.raises(ValueError, match="duplicate C\\+\\+ write checksum intent"):
        cpp.checksum_intents()
    with pytest.raises(ValueError, match="one WriteChecksum variant of form digest"):
        java.write_checksum_spec()


def test_checksum_accessor_drift():
    accessor = MetadataAccessor("checksum", "Option<&str>", "")
    with pytest.raises(ValueError, match="Metadata::checksum"):
        c.metadata_context([accessor])
    with pytest.raises(ValueError, match="no checksum accessor"):
        c.metadata_context([])
    for convert in (cpp.metadata_field, java.metadata_field):
        with pytest.raises(ValueError, match="Metadata::checksum"):
            convert(accessor)


def test_java_public_field_order_survives_core_reordering(options):
    expected = {
        "ComposeOptions": "cacheControl contentType contentDisposition contentEncoding userMetadata ifMatch ifNoneMatch ifVersionMatch ifVersionNotMatch ifNotExists ifNotChanged concurrent",
        "ComposeSourceOptions": "version ifMatch ifNotChanged",
        "CopyOptions": "ifNotExists ifMatch ifNoneMatch ifVersionMatch ifVersionNotMatch ifNotChanged sourceVersion replaceMetadata userMetadata contentType contentLanguage contentDisposition contentEncoding cacheControl sourceContentLengthHint concurrent chunk",
        "DeleteOptions": "version recursive ifMatch ifNoneMatch ifVersionMatch ifVersionNotMatch ifNotChanged",
        "ListOptions": "recursive limit startAfter versions deleted glob",
        "ReadOptions": "offset length version ifMatch ifNoneMatch ifVersionMatch ifVersionNotMatch ifModifiedSince ifUnmodifiedSince concurrent chunk contentLengthHint overrideContentType overrideCacheControl overrideContentDisposition limit",
        "ReaderOptions": "version ifMatch ifNoneMatch ifVersionMatch ifVersionNotMatch ifModifiedSince ifUnmodifiedSince concurrent chunk prefetch contentLengthHint",
        "RenameOptions": "ifNotExists",
        "StatOptions": "ifMatch ifNoneMatch ifVersionMatch ifVersionNotMatch ifModifiedSince ifUnmodifiedSince version overrideContentType overrideCacheControl overrideContentDisposition checksum",
        "RestoreOptions": "version ifNotExists",
        "WriteOptions": "contentType contentDisposition cacheControl contentEncoding ifMatch ifNoneMatch userMetadata append ifNotExists concurrent chunk contentLanguage expires ifVersionMatch ifVersionNotMatch ifNotChanged checksum",
    }
    assert list(java.JAVA_OPTIONS_FIELDS) == list(expected)
    for name, keys in expected.items():
        options[name].fields.reverse()
        model = java.options_class(options[name], {})
        assert [f["camel"] for f in model["properties"]] == keys.split(), name


def test_java_option_selection_and_defaults(options):
    core = options["ReadOptions"]
    core.fields.extend(
        [OptionField("future", OptionKind.USIZE, []), OptionField("extra", OptionKind.OPTION_U64, [])]
    )
    model = java.options_class(core, {})
    expressions = {f["name"]: f["expr"] for f in model["rs_fields"]}
    assert expressions["future"] == "0" and expressions["extra"] == "None"
    assert expressions["checksum"] == "false"
    assert expressions["range"] == "convert::read_range_fields(env, options)?"
    core.fields.append(core.fields[-1])
    with pytest.raises(ValueError, match="duplicate field extra"):
        java.select_options_fields(core)
    core = options["ListOptions"]
    core.fields = [f for f in core.fields if f.name != "recursive"]
    with pytest.raises(ValueError, match="missing Java field recursive"):
        java.select_options_fields(core)
    core.fields.append(OptionField("recursive", OptionKind.USIZE, []))
    with pytest.raises(ValueError, match="recursive has kind usize; Java requires bool"):
        java.select_options_fields(core)
    core = options["WriteOptions"]
    core.unmirrored.append(core.unmirrored[0])
    with pytest.raises(ValueError, match="duplicate unmirrored field checksum"):
        java.select_options_fields(core)


def test_java_metadata_constructor_and_legacy_fields():
    parsed = metadata.parse_accessors(TYPES / "metadata.rs")
    fields = java.metadata_fields(parsed)
    assert [f["camel"] for f in fields] == [
        "mode",
        "current",
        "deleted",
        "cacheControl",
        "contentLength",
        "contentMd5",
        "contentType",
        "contentEncoding",
        "contentLanguage",
        "lastModified",
        "etag",
        "contentDisposition",
        "version",
        "userMetadata",
        "checksum",
    ]
    assert "".join(f["jni_type"] for f in fields) == (
        "ILjava/lang/Boolean;ZLjava/lang/String;JLjava/lang/String;Ljava/lang/String;"
        "Ljava/lang/String;Ljava/lang/String;Ljava/time/Instant;Ljava/lang/String;"
        "Ljava/lang/String;Ljava/lang/String;Ljava/util/Map;Lorg/apache/opendal/Metadata$Checksum;"
    )
    with pytest.raises(ValueError, match="missing Java field content_type"):
        java.metadata_fields([f for f in parsed if f.name != "content_type"])
    with pytest.raises(ValueError, match="duplicate Java field is_deleted"):
        java.metadata_fields([*parsed, MetadataAccessor("is_deleted", "bool", "")])
    next(a for a in parsed if a.name == "mode").output = "u64"
    with pytest.raises(ValueError, match="mode has kind u64; Java requires mode"):
        java.metadata_fields(parsed)


def test_java_option_links_and_capability_refs(options):
    lines = [
        "Use [`Self::start_after`] & [`crate::Capability::list_with_recursive`]",
        "or [the guide](https://example.com/list?a=b&c=d).",
        "See [`Self::glob`], [`ReadOptions::chunk`], [`ReadOptions::checksum`],",
        "[`CopyOptions`], [`DeleterOptions`], [`crate::Reader::fetch`], and [`Metadata::checksum`].",
        "",
        "Check `Capability::list_with_recursive` and `Capability::list_with_versions`.",
    ]
    assert java.option_javadoc(lines, "ListOptions", None, {"checksum": "checksum"}) == (
        "Use {@link #startAfter} &amp; {@link Capability#listWithRecursive} "
        'or <a href="https://example.com/list?a=b&amp;c=d">the guide</a>. '
        "See {@link #glob}, {@link ReadOptions#chunk}, {@code ReadOptions::checksum}, "
        "{@link CopyOptions}, {@code DeleterOptions}, {@code Reader::fetch}, and {@link Metadata#checksum}."
    )
    core = options["ListOptions"]
    next(f for f in core.fields if f.name == "glob").doc = lines
    prop = next(p for p in java.options_class(core, {})["properties"] if p["camel"] == "glob")
    assert prop["see_also"] == ["Capability#listWithRecursive", "Capability#listWithVersions"]


def test_service_config_markdown_and_rustdoc_links():
    field = Config(
        "root_path",
        ConfigType.STRING,
        False,
        comments=(
            "Builder::build through [`Operator::new`] fails with `ErrorKind::ConfigInvalid`.\n\n"
            "- [`guide`](https://example.org)\n- **required**\nfor `<root>&`\n\n"
            '1. "first"\n2. <https://example.org>'
        ),
    )
    assert (
        java.make_field(field, ["ConfigInvalid"])
        == """/**
 * <p>Building the operator through {@link Operator} fails with {@link OpenDALException.Code#ConfigInvalid}.</p>
 * <ul>
 * <li><a href="https://example.org"><code>guide</code></a></li>
 * <li><strong>required</strong>
 * for <code>&lt;root&gt;&amp;</code></li>
 * </ul>
 * <ol>
 * <li>&quot;first&quot;</li>
 * <li><a href="https://example.org">https://example.org</a></li>
 * </ol>
 */
public final @NonNull String rootPath;"""
    )
