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

from uuid import uuid4

import pytest

from opendal.exceptions import ConditionNotMatch, Unsupported


class FsPath:
    def __init__(self, path: str) -> None:
        self.path = path

    def __fspath__(self) -> str:
        """Return the string path."""
        return self.path


class PathLikeDict(dict):
    def __fspath__(self) -> str:
        """Raise, so the test sees that the dict converts as a path."""
        message = "fspath called"
        raise RuntimeError(message)


@pytest.mark.need_capability("write", "read", "delete")
def test_sync_compose(operator):
    prefix = f"test_compose_{uuid4()}/"
    a, b, target = f"{prefix}a", f"{prefix}b", f"{prefix}target"
    operator.write(a, b"a")
    operator.write(b, b"bc")
    try:
        if not operator.capability().compose:
            with pytest.raises(Unsupported):
                operator.compose([a, a, b], target)
            return
        meta = operator.compose([a, a, b], target)
        assert operator.read(target) == b"aabc"
        assert meta.content_length == 4
    finally:
        for path in [a, b, target]:
            operator.delete(path)


@pytest.mark.asyncio
@pytest.mark.need_capability("write", "read", "delete")
async def test_async_compose(async_operator):
    prefix = f"test_async_compose_{uuid4()}/"
    a, b, target = f"{prefix}a", f"{prefix}b", f"{prefix}target"
    await async_operator.write(a, b"a")
    await async_operator.write(b, b"bc")
    try:
        if not async_operator.capability().compose:
            with pytest.raises(Unsupported):
                await async_operator.compose([a, a, b], target)
            return
        meta = await async_operator.compose([a, a, b], target)
        assert await async_operator.read(target) == b"aabc"
        assert meta.content_length == 4
    finally:
        for path in [a, b, target]:
            await async_operator.delete(path)


@pytest.mark.need_capability(
    "write",
    "read",
    "stat",
    "delete",
    "compose",
    "compose_with_source_version",
    "compose_with_if_version_match",
    "compose_with_user_metadata",
)
def test_sync_compose_options(service_name, operator):
    prefix = f"test_compose_options_{uuid4()}/"
    a, b, target = f"{prefix}a", f"{prefix}b", f"{prefix}target"
    operator.write(a, b"a")
    operator.write(b, b"bc")
    try:
        source = operator.stat(a)
        meta = operator.compose(
            [FsPath(b), {"path": FsPath(a), "version": source.version}],
            FsPath(target),
            content_type="text/plain",
            user_metadata={"key": "value"},
        )
        assert operator.read(target) == b"bca"
        stat = operator.stat(target)
        assert stat.is_file
        assert stat.content_length == 3
        if service_name == "gcs":
            assert stat.content_type == "text/plain"
        assert stat.user_metadata == {"key": "value"}
        assert meta.version == stat.version

        # Core compares `if_not_changed` with `version` and `if_version_match`
        # before it sends a request.
        stale = {"path": a, "version": f"{source.version}0", "if_not_changed": source}
        with pytest.raises(ConditionNotMatch, match="source version"):
            operator.compose([stale], f"{prefix}other")
        with pytest.raises(ConditionNotMatch, match="if_version_match"):
            operator.compose(
                [a], target, if_version_match=f"{stat.version}0", if_not_changed=stat
            )
    finally:
        for path in [a, b, target]:
            operator.delete(path)


@pytest.mark.asyncio
@pytest.mark.need_capability(
    "write",
    "read",
    "stat",
    "delete",
    "compose",
    "compose_with_source_version",
    "compose_with_if_version_match",
    "compose_with_user_metadata",
)
async def test_async_compose_options(service_name, async_operator):
    prefix = f"test_async_compose_options_{uuid4()}/"
    a, b, target = f"{prefix}a", f"{prefix}b", f"{prefix}target"
    await async_operator.write(a, b"a")
    await async_operator.write(b, b"bc")
    try:
        source = await async_operator.stat(a)
        meta = await async_operator.compose(
            [FsPath(b), {"path": FsPath(a), "version": source.version}],
            FsPath(target),
            content_type="text/plain",
            user_metadata={"key": "value"},
        )
        assert await async_operator.read(target) == b"bca"
        stat = await async_operator.stat(target)
        assert stat.is_file
        assert stat.content_length == 3
        if service_name == "gcs":
            assert stat.content_type == "text/plain"
        assert stat.user_metadata == {"key": "value"}
        assert meta.version == stat.version

        stale = {"path": a, "version": f"{source.version}0", "if_not_changed": source}
        with pytest.raises(ConditionNotMatch, match="source version"):
            await async_operator.compose([stale], f"{prefix}other")
        with pytest.raises(ConditionNotMatch, match="if_version_match"):
            await async_operator.compose(
                [a], target, if_version_match=f"{stat.version}0", if_not_changed=stat
            )
    finally:
        for path in [a, b, target]:
            await async_operator.delete(path)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("sources", "message"),
    [
        ("a", "not a single source"),
        (b"a", "not a single source"),
        (FsPath("a"), "not a single source"),
        ({"path": "a"}, "not a single source"),
        (["a", {"path": "b", "generation": "1"}], "unexpected source key 'generation'"),
        (["a", {"version": "1"}], "without a 'path' key"),
        (["a", {"path": "b", 1: "1"}], "keys must be strings"),
        (["a", 1], "expected str, bytes or os.PathLike object"),
    ],
)
async def test_compose_rejects_bad_sources(operator, async_operator, sources, message):
    with pytest.raises(TypeError, match=message):
        operator.compose(sources, "target")
    with pytest.raises(TypeError, match=message):
        await async_operator.compose(sources, "target")


@pytest.mark.asyncio
async def test_compose_converts_path_like_dict_as_path(operator, async_operator):
    with pytest.raises(RuntimeError, match="fspath called"):
        operator.compose([PathLikeDict(path="a")], "target")
    with pytest.raises(RuntimeError, match="fspath called"):
        await async_operator.compose([PathLikeDict(path="a")], "target")
