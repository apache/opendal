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

from opendal.exceptions import ConditionNotMatch, ConfigInvalid, NotFound, Unsupported

DELETE_CONDITIONS = ("if_none_match", "if_version_match", "if_version_not_match")


def has_identity(meta):
    return meta.version is not None or (
        meta.etag is not None and not meta.etag.startswith('W/"')
    )


@pytest.fixture
def versioned_file(operator):
    path = f"test_delete_version_{uuid4()}.txt"
    operator.write(path, b"first")
    first = operator.stat(path).version
    if first is None:
        operator.delete(path)
        pytest.skip("backend does not return version")
    operator.write(path, b"second")
    current = operator.stat(path).version
    try:
        assert current is not None
        assert current != first
        assert operator.stat(path, version=first).version == first
        yield path, first, current
    finally:
        operator.delete(path, version=current)


@pytest.mark.need_capability(
    "write", "stat", "delete", "delete_with_version", "stat_with_version"
)
def test_delete_version(operator, versioned_file):
    path, first, current = versioned_file
    operator.delete(path, version=first)
    with pytest.raises(NotFound):
        operator.stat(path, version=first)
    assert operator.stat(path).version == current


@pytest.mark.need_capability("write", "stat", "delete", "delete_with_recursive")
@pytest.mark.parametrize("suffix", ["", "/nested/file.txt"])
def test_delete_recursive(operator, suffix):
    base = f"test_delete_recursive_{uuid4()}"
    path = base + suffix
    operator.write(path, b"test content")
    assert operator.exists(path)
    operator.delete(base + "/" if suffix else base, recursive=True)
    assert not operator.exists(path)


@pytest.mark.need_capability("write", "stat", "delete")
def test_delete_default_params_unchanged(operator):
    path = f"test_delete_default_{uuid4()}.txt"
    operator.write(path, b"test content")
    assert operator.exists(path)
    operator.delete(path)
    assert not operator.exists(path)


@pytest.mark.need_capability(
    "write", "stat", "delete", "delete_with_version", "stat_with_version"
)
@pytest.mark.asyncio
async def test_async_delete_version(async_operator, versioned_file):
    path, first, current = versioned_file
    await async_operator.delete(path, version=first)
    with pytest.raises(NotFound):
        await async_operator.stat(path, version=first)
    assert (await async_operator.stat(path)).version == current


@pytest.mark.need_capability("write", "stat", "delete", "delete_with_recursive")
@pytest.mark.parametrize("suffix", ["", "/nested/file.txt"])
@pytest.mark.asyncio
async def test_async_delete_recursive(async_operator, suffix):
    base = f"test_delete_recursive_{uuid4()}"
    path = base + suffix
    await async_operator.write(path, b"test content")
    assert await async_operator.exists(path)
    await async_operator.delete(base + "/" if suffix else base, recursive=True)
    assert not await async_operator.exists(path)


@pytest.mark.need_capability("write", "stat", "delete")
@pytest.mark.asyncio
async def test_async_delete_default_params_unchanged(async_operator):
    path = f"test_delete_default_{uuid4()}.txt"
    await async_operator.write(path, b"test content")
    assert await async_operator.exists(path)
    await async_operator.delete(path)
    assert not await async_operator.exists(path)


@pytest.mark.need_capability("write", "stat", "delete")
def test_delete_with_conditions(operator):
    path = f"test_delete_conditions_{uuid4()}.txt"
    operator.write(path, b"test content")
    try:
        cap = operator.capability()
        for name in DELETE_CONDITIONS:
            if not getattr(cap, f"delete_with_{name}"):
                with pytest.raises(Unsupported, match=name):
                    operator.delete(path, **{name: "1"})
        meta = operator.stat(path)
        if cap.delete_with_if_none_match and meta.etag is not None:
            with pytest.raises(ConditionNotMatch):
                operator.delete(path, if_none_match=meta.etag)
        if cap.delete_with_if_version_match and meta.version is not None:
            with pytest.raises(ConditionNotMatch):
                operator.delete(path, if_version_match=f"{meta.version}0")
        if cap.delete_with_if_version_not_match and meta.version is not None:
            with pytest.raises(ConditionNotMatch):
                operator.delete(path, if_version_not_match=meta.version)
        assert operator.exists(path)
    finally:
        operator.delete(path)


@pytest.mark.need_capability("write", "stat", "delete")
@pytest.mark.asyncio
async def test_async_delete_with_conditions(async_operator):
    path = f"test_async_delete_conditions_{uuid4()}.txt"
    await async_operator.write(path, b"test content")
    try:
        cap = async_operator.capability()
        for name in DELETE_CONDITIONS:
            if not getattr(cap, f"delete_with_{name}"):
                with pytest.raises(Unsupported, match=name):
                    await async_operator.delete(path, **{name: "1"})
        meta = await async_operator.stat(path)
        if cap.delete_with_if_none_match and meta.etag is not None:
            with pytest.raises(ConditionNotMatch):
                await async_operator.delete(path, if_none_match=meta.etag)
        if cap.delete_with_if_version_match and meta.version is not None:
            with pytest.raises(ConditionNotMatch):
                await async_operator.delete(path, if_version_match=f"{meta.version}0")
        if cap.delete_with_if_version_not_match and meta.version is not None:
            with pytest.raises(ConditionNotMatch):
                await async_operator.delete(path, if_version_not_match=meta.version)
        assert await async_operator.exists(path)
    finally:
        await async_operator.delete(path)


@pytest.mark.need_capability("write", "stat", "delete")
def test_delete_if_not_changed(operator):
    path = f"test_delete_if_not_changed_{uuid4()}.txt"
    operator.write(path, b"first")
    stale = operator.stat(path)
    operator.write(path, b"second")
    try:
        cap = operator.capability()
        if not has_identity(stale):
            with pytest.raises(ConfigInvalid):
                operator.delete(path, if_not_changed=stale)
        elif not (cap.delete_with_if_match or cap.delete_with_if_version_match):
            with pytest.raises(Unsupported):
                operator.delete(path, if_not_changed=stale)
        else:
            with pytest.raises(ConditionNotMatch):
                operator.delete(path, if_not_changed=stale)
            assert operator.read(path) == b"second"
            operator.delete(path, if_not_changed=operator.stat(path))
            assert not operator.exists(path)
    finally:
        operator.delete(path)


@pytest.mark.need_capability("write", "stat", "delete")
@pytest.mark.asyncio
async def test_async_delete_if_not_changed(async_operator):
    path = f"test_async_delete_if_not_changed_{uuid4()}.txt"
    await async_operator.write(path, b"first")
    stale = await async_operator.stat(path)
    await async_operator.write(path, b"second")
    try:
        cap = async_operator.capability()
        if not has_identity(stale):
            with pytest.raises(ConfigInvalid):
                await async_operator.delete(path, if_not_changed=stale)
        elif not (cap.delete_with_if_match or cap.delete_with_if_version_match):
            with pytest.raises(Unsupported):
                await async_operator.delete(path, if_not_changed=stale)
        else:
            with pytest.raises(ConditionNotMatch):
                await async_operator.delete(path, if_not_changed=stale)
            assert await async_operator.read(path) == b"second"
            fresh = await async_operator.stat(path)
            await async_operator.delete(path, if_not_changed=fresh)
            assert not await async_operator.exists(path)
    finally:
        await async_operator.delete(path)
