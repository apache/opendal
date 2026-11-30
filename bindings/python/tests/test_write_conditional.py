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

from opendal.exceptions import ConditionNotMatch, ConfigInvalid, Unsupported

VERSION_CONDITIONS = ("if_version_match", "if_version_not_match")


def has_identity(meta):
    return meta.version is not None or (
        meta.etag is not None and not meta.etag.startswith('W/"')
    )


@pytest.mark.need_capability("write", "stat", "write_with_if_match")
def test_write_accepts_if_match_param(service_name, operator, async_operator):
    path = f"test_write_if_match_{uuid4()}.txt"
    operator.write(path, b"initial content")
    etag = operator.stat(path).etag
    if etag is None:
        pytest.skip("backend does not return etag")
    operator.write(path, b"test content", if_match=etag)


@pytest.mark.need_capability("write", "write_with_if_none_match")
def test_write_accepts_if_none_match_param(service_name, operator, async_operator):
    path = f"test_write_if_none_match_{uuid4()}.txt"
    operator.write(path, b"test content", if_none_match="etag456")


@pytest.mark.need_capability("write", "write_with_if_not_exists")
def test_write_accepts_if_not_exists_param(service_name, operator, async_operator):
    path = f"test_write_if_not_exists_{uuid4()}.txt"
    operator.write(path, b"test content", if_not_exists=True)


@pytest.mark.need_capability("write")
def test_write_default_params_unchanged(service_name, operator, async_operator):
    path = f"test_write_default_{uuid4()}.txt"
    operator.write(path, b"test content")


@pytest.mark.need_capability("write", "stat", "write_with_if_match")
@pytest.mark.asyncio
async def test_async_write_accepts_if_match_param(
    service_name, operator, async_operator
):
    path = f"test_async_write_if_match_{uuid4()}.txt"
    await async_operator.write(path, b"initial content")
    meta = await async_operator.stat(path)
    if meta.etag is None:
        pytest.skip("backend does not return etag")
    await async_operator.write(path, b"test content", if_match=meta.etag)


@pytest.mark.need_capability("write", "write_with_if_none_match")
@pytest.mark.asyncio
async def test_async_write_accepts_if_none_match_param(
    service_name, operator, async_operator
):
    path = f"test_async_write_if_none_match_{uuid4()}.txt"
    await async_operator.write(path, b"test content", if_none_match="etag456")


@pytest.mark.need_capability("write", "write_with_if_not_exists")
@pytest.mark.asyncio
async def test_async_write_accepts_if_not_exists_param(
    service_name, operator, async_operator
):
    path = f"test_async_write_if_not_exists_{uuid4()}.txt"
    await async_operator.write(path, b"test content", if_not_exists=True)


@pytest.mark.need_capability("write", "read", "stat", "delete")
def test_write_with_version_conditions(operator):
    path = f"test_write_version_conditions_{uuid4()}.txt"
    operator.write(path, b"first")
    try:
        cap = operator.capability()
        for name in VERSION_CONDITIONS:
            if not getattr(cap, f"write_with_{name}"):
                with pytest.raises(Unsupported, match=name):
                    operator.write(path, b"rejected", **{name: "1"})
                with pytest.raises(Unsupported, match=name):
                    operator.open(path, "wb", **{name: "1"})
        version = operator.stat(path).version
        if cap.write_with_if_version_match and version is not None:
            with pytest.raises(ConditionNotMatch):
                operator.write(path, b"rejected", if_version_match=f"{version}0")
            operator.write(path, b"second", if_version_match=version)
            version = operator.stat(path).version
        if cap.write_with_if_version_not_match and version is not None:
            with pytest.raises(ConditionNotMatch):
                operator.write(path, b"rejected", if_version_not_match=version)
        assert operator.read(path) != b"rejected"
    finally:
        operator.delete(path)


@pytest.mark.need_capability("write", "read", "stat", "delete")
@pytest.mark.asyncio
async def test_async_write_with_version_conditions(async_operator):
    path = f"test_async_write_version_conditions_{uuid4()}.txt"
    await async_operator.write(path, b"first")
    try:
        cap = async_operator.capability()
        for name in VERSION_CONDITIONS:
            if not getattr(cap, f"write_with_{name}"):
                with pytest.raises(Unsupported, match=name):
                    await async_operator.write(path, b"rejected", **{name: "1"})
                with pytest.raises(Unsupported, match=name):
                    await async_operator.open(path, "wb", **{name: "1"})
        version = (await async_operator.stat(path)).version
        if cap.write_with_if_version_match and version is not None:
            with pytest.raises(ConditionNotMatch):
                await async_operator.write(
                    path, b"rejected", if_version_match=f"{version}0"
                )
            await async_operator.write(path, b"second", if_version_match=version)
            version = (await async_operator.stat(path)).version
        if cap.write_with_if_version_not_match and version is not None:
            with pytest.raises(ConditionNotMatch):
                await async_operator.write(
                    path, b"rejected", if_version_not_match=version
                )
        assert await async_operator.read(path) != b"rejected"
    finally:
        await async_operator.delete(path)


@pytest.mark.need_capability("write", "read", "stat", "delete")
def test_write_if_not_changed(operator):
    path = f"test_write_if_not_changed_{uuid4()}.txt"
    operator.write(path, b"first")
    stale = operator.stat(path)
    operator.write(path, b"second")
    try:
        cap = operator.capability()
        if not has_identity(stale):
            with pytest.raises(ConfigInvalid):
                operator.write(path, b"rejected", if_not_changed=stale)
            with pytest.raises(ConfigInvalid):
                operator.open(path, "wb", if_not_changed=stale)
        elif not (cap.write_with_if_match or cap.write_with_if_version_match):
            with pytest.raises(Unsupported):
                operator.write(path, b"rejected", if_not_changed=stale)
        else:
            with pytest.raises(ConditionNotMatch):
                operator.write(path, b"rejected", if_not_changed=stale)
            fresh = operator.stat(path)
            with pytest.raises(ConditionNotMatch, match="conflicts"):
                operator.open(path, "wb", if_not_changed=fresh, if_match='"other"')
            with operator.open(path, "wb", if_not_changed=fresh) as file:
                file.write(b"third")
            assert operator.read(path) == b"third"
        assert operator.read(path) != b"rejected"
    finally:
        operator.delete(path)


@pytest.mark.need_capability("write", "read", "stat", "delete")
@pytest.mark.asyncio
async def test_async_write_if_not_changed(async_operator):
    path = f"test_async_write_if_not_changed_{uuid4()}.txt"
    await async_operator.write(path, b"first")
    stale = await async_operator.stat(path)
    await async_operator.write(path, b"second")
    try:
        cap = async_operator.capability()
        if not has_identity(stale):
            with pytest.raises(ConfigInvalid):
                await async_operator.write(path, b"rejected", if_not_changed=stale)
            with pytest.raises(ConfigInvalid):
                await async_operator.open(path, "wb", if_not_changed=stale)
        elif not (cap.write_with_if_match or cap.write_with_if_version_match):
            with pytest.raises(Unsupported):
                await async_operator.write(path, b"rejected", if_not_changed=stale)
        else:
            with pytest.raises(ConditionNotMatch):
                await async_operator.write(path, b"rejected", if_not_changed=stale)
            fresh = await async_operator.stat(path)
            with pytest.raises(ConditionNotMatch, match="conflicts"):
                await async_operator.write(
                    path, b"rejected", if_not_changed=fresh, if_match='"other"'
                )
            await async_operator.write(path, b"third", if_not_changed=fresh)
            assert await async_operator.read(path) == b"third"
        assert await async_operator.read(path) != b"rejected"
    finally:
        await async_operator.delete(path)
