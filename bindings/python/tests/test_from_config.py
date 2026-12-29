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
import pickle
import typing
from collections import UserDict
from datetime import timedelta
from pathlib import PurePosixPath
from types import MappingProxyType

import pytest

import opendal
from opendal.config import (
    CapabilityOverrideLayerConfig,
    ConcurrentLimitLayerConfig,
    FsConfig,
    HdfsNativeConfig,
    MiniMokaConfig,
    MokaConfig,
    RetryLayerConfig,
    S3Config,
)
from opendal.exceptions import ConfigInvalid, Unsupported


@pytest.mark.need_hint("shared")
def test_from_config_constructs_configured_service(service_name, setup_config):
    operator = opendal.Operator.from_config(
        {"scheme": service_name, **setup_config}  # type: ignore[arg-type]
    )
    assert isinstance(operator, opendal.Operator)


def test_async_from_config_returns_expected_type():
    operator = opendal.AsyncOperator.from_config({"scheme": "memory"})
    assert isinstance(operator, opendal.AsyncOperator)


def test_from_config_operator_pickle(tmp_path):
    operator = opendal.Operator.from_config(FsConfig(scheme="fs", root=tmp_path))
    operator.write("test", b"hello")

    deserialized = pickle.loads(pickle.dumps(operator))
    assert deserialized.read("test") == b"hello"


def test_from_config_unsupported_scheme_raises():
    with pytest.raises(Unsupported):
        opendal.Operator.from_config({"scheme": "thisdoesnotexist"})  # type: ignore[arg-type]


def test_from_config_missing_scheme_raises():
    with pytest.raises(Unsupported):
        opendal.Operator.from_config({"bucket": "b"})  # type: ignore[arg-type]


def test_config_is_plain_dict_at_runtime():
    cfg = S3Config(scheme="s3", bucket="b")
    assert cfg == {"scheme": "s3", "bucket": "b"}
    assert type(cfg) is dict


def test_from_config_stringifies_native_values():
    # Non-string values are converted to the flat string map core consumes; the
    # always-enabled memory service ignores the probe keys.
    op = opendal.Operator.from_config(
        {"scheme": "memory", "probe_flag": True, "probe_path": PurePosixPath("/x")}  # type: ignore[arg-type]
    )
    _, args = op.__reduce__()
    assert args[1]["probe_flag"] == "true"
    assert args[1]["probe_path"] == "/x"


@pytest.mark.parametrize(
    ("config_type", "scheme_attr", "cache_scheme"),
    [
        (MokaConfig, "Moka", "moka"),
        (MiniMokaConfig, "MiniMoka", "mini-moka"),
    ],
)
@pytest.mark.parametrize(
    "duration", ["2s", timedelta(days=1, seconds=2, microseconds=3)]
)
def test_from_config_cache_durations(config_type, scheme_attr, cache_scheme, duration):
    if not hasattr(opendal.services.Scheme, scheme_attr):
        pytest.skip(f"{cache_scheme} service is not enabled")
    config = config_type(
        scheme=cache_scheme, time_to_live=duration, time_to_idle=duration
    )
    operator = opendal.Operator.from_config(config)
    operator.write("test", b"hello")
    assert operator.read("test") == b"hello"
    _, args = operator.__reduce__()
    expected = "2s" if isinstance(duration, str) else "86402000003us"
    assert args[1]["time_to_live"] == expected
    assert args[1]["time_to_idle"] == expected


class TimedeltaSubclass(timedelta):
    microseconds = 0


@pytest.mark.parametrize("operator_type", [opendal.Operator, opendal.AsyncOperator])
@pytest.mark.parametrize(
    ("duration", "expected"),
    [
        (timedelta(0), "0us"),
        (timedelta(microseconds=-1), "-1us"),
        (timedelta(days=2, seconds=3, microseconds=4), "172803000004us"),
        (timedelta.min, "-86399999913600000000us"),
        (timedelta.max, "86399999999999999999us"),
        (TimedeltaSubclass(microseconds=1), "1us"),
    ],
)
def test_from_config_timedelta_precision(operator_type, duration, expected):
    operator = operator_type.from_config(
        {"scheme": "memory", "probe_duration": duration}  # type: ignore[arg-type]
    )
    _, args = operator.__reduce__()
    assert args[1]["probe_duration"] == expected


def test_from_config_stringifies_flat_list_and_tuple():
    op = opendal.Operator.from_config(
        {
            "scheme": "memory",
            "probe_list": ["a", "b"],
            "probe_tuple": (
                "x",
                1,
                True,
                PurePosixPath("/p"),
                timedelta(seconds=1),
            ),
        }  # type: ignore[arg-type]
    )
    _, args = op.__reduce__()
    assert args[1]["probe_list"] == "a,b"
    assert args[1]["probe_tuple"] == "x,1,true,/p,1000000us"


def _s3_with_tags(tags: object) -> S3Config:
    """Build an offline S3 config with `tags` as `assume_role_session_tags`."""
    return {
        "scheme": "s3",
        "bucket": "b",
        "region": "us-east-1",
        "assume_role_session_tags": tags,
    }  # type: ignore[typeddict-item, return-value]


@pytest.mark.parametrize("operator_type", [opendal.Operator, opendal.AsyncOperator])
def test_from_config_lowers_map_option_dict_to_json_object(operator_type):
    op = operator_type.from_config(
        _s3_with_tags({"fs.defaultFS": "hdfs://ns", "Team": "a,b=c"})
    )
    _, args = op.__reduce__()
    assert (
        args[1]["assume_role_session_tags"]
        == '{"Team":"a,b=c","fs.defaultFS":"hdfs://ns"}'
    )


def test_from_config_map_option_values_survive_json_encoding():
    value = {'quote"': "back\\slash", "newline": "a\nb", "control": "\x01", "ü": "ß"}
    op = opendal.Operator.from_config(_s3_with_tags(value))
    _, args = op.__reduce__()
    assert json.loads(args[1]["assume_role_session_tags"]) == value


def test_from_config_empty_map_option_dict_is_explicit_empty_object():
    op = opendal.Operator.from_config(_s3_with_tags({}))
    _, args = op.__reduce__()
    assert args[1]["assume_role_session_tags"] == "{}"


@pytest.mark.parametrize("operator_type", [opendal.Operator, opendal.AsyncOperator])
def test_from_config_rejects_dict_for_non_map_option(operator_type):
    # `fs.root` is a string option, so a dict must not reach the service as a
    # JSON string (it would become a directory named `{"directory":"data"}`).
    with pytest.raises(Unsupported, match="map-valued options"):
        operator_type.from_config(
            {"scheme": "fs", "root": {"directory": "data"}}  # type: ignore[typeddict-item]
        )


@pytest.mark.parametrize("operator_type", [opendal.Operator, opendal.AsyncOperator])
def test_from_config_rejects_dict_for_context_and_layer_options(operator_type):
    with pytest.raises(Unsupported, match="map-valued options"):
        operator_type.from_config(
            {"scheme": "memory"},
            context={"http": {"proxy": {"url": "http://proxy"}}},  # type: ignore[dict-item]
        )
    with pytest.raises(Unsupported, match="map-valued options"):
        operator_type.from_config(
            {"scheme": "memory"},
            layers=[{"name": "retry", "factor": {"a": "1"}}],  # type: ignore[list-item]
        )


@pytest.mark.parametrize(
    "bad_tags",
    [
        {"a": 1},
        {1: "a"},
        {"a": None},
        {"a": {"b": "c"}},
        {"a": ["x"]},
        {"a": b"x"},
    ],
)
def test_from_config_rejects_map_option_dict_with_non_str_members(bad_tags):
    with pytest.raises(Unsupported, match="must map str keys to str values"):
        opendal.Operator.from_config(_s3_with_tags(bad_tags))


class IdentityKey(str):
    """A str subclass whose equal-content instances are distinct dict keys."""

    __hash__ = object.__hash__

    def __eq__(self, other: object) -> bool:
        """Compare by identity."""
        return self is other


def test_from_config_rejects_dict_keys_with_equal_content():
    value = {IdentityKey("Team"): "a", IdentityKey("Team"): "b"}
    assert len(value) == 2
    with pytest.raises(ConfigInvalid, match="repeats a key"):
        opendal.Operator.from_config(_s3_with_tags(value))


@pytest.mark.parametrize("operator_type", [opendal.Operator, opendal.AsyncOperator])
def test_from_config_s3_session_tags_from_dict(operator_type):
    op = operator_type.from_config(
        S3Config(
            scheme="s3",
            bucket="b",
            region="us-east-1",
            assume_role_session_tags={"Team": "x"},
        )
    )
    _, args = op.__reduce__()
    assert args[1]["assume_role_session_tags"] == '{"Team":"x"}'
    if operator_type is opendal.Operator:
        restored = pickle.loads(pickle.dumps(op))
        _, restored_args = restored.__reduce__()
        assert restored_args[1]["assume_role_session_tags"] == '{"Team":"x"}'


@pytest.mark.parametrize("operator_type", [opendal.Operator, opendal.AsyncOperator])
def test_from_config_map_option_with_unnormalized_scheme(operator_type):
    op = operator_type.from_config(
        {
            "scheme": " S3 ",
            "bucket": "b",
            "region": "us-east-1",
            "assume_role_session_tags": {"Team": "x"},
        }  # type: ignore[arg-type]
    )
    _, args = op.__reduce__()
    assert args[1]["assume_role_session_tags"] == '{"Team":"x"}'


@pytest.mark.skipif(
    not hasattr(opendal.services.Scheme, "HdfsNative"),
    reason="requires the services-hdfs-native feature",
)
def test_from_config_hdfs_native_options_keep_key_case():
    # With `name_node="default"`, the hdfs-native client reads `fs.defaultFS`
    # from `options` while building, without contacting a NameNode.
    opendal.Operator.from_config(
        HdfsNativeConfig(
            scheme="hdfs-native",
            name_node="default",
            root="/tmp",
            options={"fs.defaultFS": "hdfs://127.0.0.1:9000"},
        )
    )
    with pytest.raises(ConfigInvalid, match="No fs.defaultFS setting found"):
        opendal.Operator.from_config(
            HdfsNativeConfig(
                scheme="hdfs-native",
                name_node="default",
                root="/tmp",
                options={"fs.defaultfs": "hdfs://127.0.0.1:9000"},
            )
        )


class BytesPathLike:
    def __fspath__(self) -> bytes:
        """Return a bytes path."""
        return b"/tmp/bytes-path"


def _make_cyclic_list() -> list[object]:
    cyclic: list[object] = []
    cyclic.append(cyclic)
    return cyclic


@pytest.mark.parametrize("operator_type", [opendal.Operator, opendal.AsyncOperator])
@pytest.mark.parametrize(
    "bad_value",
    [
        b"/tmp/foo",
        bytearray(b"/tmp/foo"),
        memoryview(b"/tmp/foo"),
        BytesPathLike(),
        {"a": "1"},
        [{"a": "1"}],
        ({"a": "1"},),
        MappingProxyType({"a": "1", "b": "2"}),
        UserDict({"a": "1"}),
        {"a", "b"},
        frozenset({"a", "b"}),
        [["nested"]],
        (("nested",),),
        _make_cyclic_list(),
        [b"/tmp/foo"],
        [MappingProxyType({"a": "1"})],
    ],
)
def test_from_config_rejects_unsupported_values(operator_type, bad_value):
    with pytest.raises(Unsupported):
        operator_type.from_config(
            {"scheme": "memory", "probe": bad_value}  # type: ignore[arg-type]
        )


def test_from_config_rejects_bytes_root_for_fs():
    with pytest.raises(Unsupported):
        opendal.Operator.from_config(
            {"scheme": "fs", "root": b"/tmp/foo"}  # type: ignore[arg-type]
        )


@pytest.mark.parametrize("operator_type", [opendal.Operator, opendal.AsyncOperator])
@pytest.mark.parametrize("factor", [float("nan"), float("inf"), float("-inf")])
def test_from_config_rejects_nonfinite_floats(operator_type, factor):
    with pytest.raises(ConfigInvalid, match="config floats must be finite"):
        operator_type.from_config(
            {"scheme": "memory"}, layers=[RetryLayerConfig(name="retry", factor=factor)]
        )


@pytest.mark.parametrize("operator_type", [opendal.Operator, opendal.AsyncOperator])
def test_from_config_context_and_layers_are_keyword_only(operator_type):
    with pytest.raises(TypeError, match="positional"):
        operator_type.from_config({"scheme": "memory"}, {})
    with pytest.raises(TypeError, match="positional"):
        operator_type.from_config({"scheme": "memory"}, {}, [])


@pytest.mark.parametrize("operator_type", [opendal.Operator, opendal.AsyncOperator])
def test_from_config_applies_capability_override(operator_type):
    layer = CapabilityOverrideLayerConfig(
        name="capability_override", overrides="read=false,shared=true"
    )
    op = operator_type.from_config({"scheme": "memory"}, layers=[layer])
    assert not op.capability().read
    assert op.hints().shared

    layer["overrides"] = "shared=maybe"
    with pytest.raises(ConfigInvalid, match=r"layer\.capability_override\.overrides"):
        operator_type.from_config({"scheme": "memory"}, layers=[layer])


def test_from_config_validates_layer_options():
    with pytest.raises(ConfigInvalid, match="positive number of permits"):
        opendal.Operator.from_config(
            {"scheme": "memory"},
            layers=[ConcurrentLimitLayerConfig(name="concurrent_limit", permits=0)],
        )

    retry = RetryLayerConfig(name="retry")
    with pytest.raises(ConfigInvalid, match="duplicate name in layers list"):
        opendal.Operator.from_config({"scheme": "memory"}, layers=[retry, retry])


def test_config_type_hints_are_resolvable_at_runtime():
    hints = typing.get_type_hints(S3Config, include_extras=True)

    assert typing.get_origin(hints["bucket"]) is typing.Required
    assert typing.get_origin(hints["allow_anonymous"]) is typing.NotRequired
    assert S3Config.__required_keys__ == {"scheme", "bucket"}


def test_scheme_members_match_names_and_configs():
    members = [
        value
        for value in vars(opendal.services.Scheme).values()
        if isinstance(value, opendal.services.Scheme)
    ]
    assert members
    for member in members:
        assert getattr(opendal.services.Scheme, member.name) == member
        assert repr(member) == f"Scheme.{member.name}"
        assert hasattr(opendal.config, f"{member.name}Config")
