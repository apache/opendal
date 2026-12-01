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

from collections.abc import Iterator
from pathlib import Path
from typing import NamedTuple
from uuid import uuid4

import pytest

import opendal
from opendal.exceptions import NotFound, Unsupported


class StringPath:
    def __init__(self, path: str) -> None:
        self.path = path

    def __fspath__(self) -> str:
        """Return the string path."""
        return self.path

    def __iter__(self) -> Iterator[str]:
        """Make this path-like scalar iterable to test scalar rejection."""
        return iter((self.path,))


class BytesPath:
    def __fspath__(self) -> bytes:
        """Return bytes to test rejection of PathLike[bytes]."""
        return b"survivor"


class ScopedPath(NamedTuple):
    name: str
    attributes: dict[str, str]

    def __fspath__(self) -> str:
        """Return a path that differs from the first tuple item."""
        return f"scoped/{self.name}"


def path_like_pair(result):
    class PathLikePair(NamedTuple):
        name: str
        attributes: dict[str, str]

        def __fspath__(self) -> str:
            """Return or raise `result`, so the tuple is a path-like entry."""
            if isinstance(result, BaseException):
                raise result
            return result

    return PathLikePair("item", {})


FSPATH_FAILURES = [
    pytest.param(b"item", TypeError, id="returns-bytes"),
    pytest.param(1, TypeError, id="returns-int"),
    pytest.param(RuntimeError("fspath failed"), RuntimeError, id="raises"),
]


def raising_paths(path):
    yield path
    message = "iterator failed"
    raise RuntimeError(message)


BAD_INPUTS = [
    pytest.param(lambda path: path, TypeError, id="scalar-string"),
    pytest.param(Path, TypeError, id="scalar-path"),
    pytest.param(StringPath, TypeError, id="iterable-path-like"),
    pytest.param(lambda path: b"", TypeError, id="scalar-bytes"),
    pytest.param(lambda path: [path, None], TypeError, id="invalid-item"),
    pytest.param(lambda path: [path, path.encode()], TypeError, id="bytes-item"),
    pytest.param(lambda path: [path, BytesPath()], TypeError, id="bytes-path-like"),
    pytest.param(raising_paths, RuntimeError, id="raising-iterator"),
    pytest.param(
        lambda path: [(path, {"if_mach": "etag"})], TypeError, id="unknown-option"
    ),
    pytest.param(lambda path: [(path, "etag")], TypeError, id="non-dict-options"),
]


@pytest.mark.need_capability("read", "write", "delete")
@pytest.mark.parametrize(
    "container",
    [list, tuple, lambda paths: (path for path in paths)],
    ids=["list", "tuple", "generator"],
)
def test_sync_delete_many(operator, container):
    prefix = f"delete_many_{uuid4().hex}"
    names = [f"{prefix}_{suffix}" for suffix in ("str", "path", "custom")]
    for name in names:
        operator.write(name, b"batch delete")
    paths = [names[0], Path(names[1]), StringPath(names[2]), f"{prefix}_missing"]

    operator.delete_many(container(paths))
    operator.delete_many(container(()))

    for name in names:
        with pytest.raises(NotFound):
            operator.read(name)


@pytest.mark.asyncio
@pytest.mark.need_capability("read", "write", "delete")
@pytest.mark.parametrize(
    "container",
    [list, tuple, lambda paths: (path for path in paths)],
    ids=["list", "tuple", "generator"],
)
async def test_async_delete_many(async_operator, container):
    prefix = f"delete_many_{uuid4().hex}"
    names = [f"{prefix}_{suffix}" for suffix in ("str", "path", "custom")]
    for name in names:
        await async_operator.write(name, b"batch delete")
    paths = [names[0], Path(names[1]), StringPath(names[2]), f"{prefix}_missing"]

    assert await async_operator.delete_many(container(paths)) is None
    assert await async_operator.delete_many(container(())) is None

    for name in names:
        with pytest.raises(NotFound):
            await async_operator.read(name)


@pytest.mark.parametrize(("make_paths", "error"), BAD_INPUTS)
def test_sync_delete_many_input_error(make_paths, error):
    operator = opendal.Operator("memory")
    operator.write("survivor", b"keep")

    with pytest.raises(error):
        operator.delete_many(make_paths("survivor"))

    assert operator.read("survivor") == b"keep"


@pytest.mark.asyncio
@pytest.mark.parametrize(("make_paths", "error"), BAD_INPUTS)
async def test_async_delete_many_input_error(make_paths, error):
    operator = opendal.AsyncOperator("memory")
    await operator.write("survivor", b"keep")

    with pytest.raises(error):
        await operator.delete_many(make_paths("survivor"))

    assert await operator.read("survivor") == b"keep"


@pytest.mark.need_capability("write", "delete")
def test_sync_delete_many_with_options(operator):
    prefix = f"delete_many_options_{uuid4().hex}"
    names = [f"{prefix}_{suffix}" for suffix in ("pair", "path")]
    for name in names:
        operator.write(name, b"batch delete")

    operator.delete_many([(names[0], {"version": None}), Path(names[1])])

    for name in names:
        assert not operator.exists(name)
    if not operator.capability().delete_with_if_version_match:
        operator.write(names[0], b"kept")
        with pytest.raises(Unsupported, match="if_version_match"):
            operator.delete_many([(names[0], {"if_version_match": "1"})])
        assert operator.read(names[0]) == b"kept"
        operator.delete(names[0])


@pytest.mark.asyncio
@pytest.mark.need_capability("write", "delete")
async def test_async_delete_many_with_options(async_operator):
    prefix = f"delete_many_options_{uuid4().hex}"
    names = [f"{prefix}_{suffix}" for suffix in ("pair", "path")]
    for name in names:
        await async_operator.write(name, b"batch delete")

    await async_operator.delete_many([(names[0], {"version": None}), Path(names[1])])

    for name in names:
        assert not await async_operator.exists(name)
    if not async_operator.capability().delete_with_if_version_match:
        await async_operator.write(names[0], b"kept")
        with pytest.raises(Unsupported, match="if_version_match"):
            await async_operator.delete_many([(names[0], {"if_version_match": "1"})])
        assert await async_operator.read(names[0]) == b"kept"
        await async_operator.delete(names[0])


@pytest.mark.need_capability("write", "delete", "stat")
def test_sync_delete_many_with_concurrent(operator):
    prefix = f"delete_many_concurrent_{uuid4().hex}/"
    names = [f"{prefix}{i}" for i in range(20)]
    for name in names:
        operator.write(name, b"batch delete")

    operator.delete_many(names, concurrent=4)

    for name in names:
        assert not operator.exists(name)


@pytest.mark.asyncio
@pytest.mark.need_capability("write", "delete", "stat")
async def test_async_delete_many_with_concurrent(async_operator):
    prefix = f"delete_many_concurrent_{uuid4().hex}/"
    names = [f"{prefix}{i}" for i in range(20)]
    for name in names:
        await async_operator.write(name, b"batch delete")

    await async_operator.delete_many(names, concurrent=4)

    for name in names:
        assert not await async_operator.exists(name)


def test_sync_delete_many_path_like_tuple():
    operator = opendal.Operator("memory")
    path = ScopedPath("item", {})
    operator.write("item", b"unrelated")
    operator.write(path, b"selected")

    operator.delete_many([path])

    assert not operator.exists(path)
    assert operator.read("item") == b"unrelated"


@pytest.mark.asyncio
async def test_async_delete_many_path_like_tuple():
    operator = opendal.AsyncOperator("memory")
    path = ScopedPath("item", {})
    await operator.write("item", b"unrelated")
    await operator.write(path, b"selected")

    await operator.delete_many([path])

    assert not await operator.exists(path)
    assert await operator.read("item") == b"unrelated"


@pytest.mark.parametrize(("result", "error"), FSPATH_FAILURES)
def test_sync_delete_many_path_like_tuple_error(result, error):
    operator = opendal.Operator("memory")
    operator.write("survivor", b"keep")
    operator.write("item", b"keep")

    with pytest.raises(error):
        operator.delete_many(["survivor", path_like_pair(result)])

    assert operator.read("survivor") == b"keep"
    assert operator.read("item") == b"keep"


@pytest.mark.asyncio
@pytest.mark.parametrize(("result", "error"), FSPATH_FAILURES)
async def test_async_delete_many_path_like_tuple_error(result, error):
    operator = opendal.AsyncOperator("memory")
    await operator.write("survivor", b"keep")
    await operator.write("item", b"keep")

    with pytest.raises(error):
        await operator.delete_many(["survivor", path_like_pair(result)])

    assert await operator.read("survivor") == b"keep"
    assert await operator.read("item") == b"keep"
