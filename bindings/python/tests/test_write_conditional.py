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


def conflicting_write_condition(meta, cap):
    version = meta.version
    etag = meta.etag
    has_strong_etag = etag is not None and not etag.startswith('W/"')
    if version is not None and (cap.write_with_if_version_match or not has_strong_etag):
        return "if_version_match", "2" if version == "1" else "1"
    if has_strong_etag:
        return "if_match", '"another"' if etag == '"other"' else '"other"'
    return None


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
def test_write_default_params_unchanged(operator):
    path = f"test_write_default_{uuid4()}.txt"
    try:
        assert operator.write(path, b"test content") is None
    finally:
        if operator.capability().delete:
            operator.delete(path)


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
    try:
        observed = operator.stat(path)
        cap = operator.capability()
        conflict = conflicting_write_condition(observed, cap)
        if conflict is None:
            with pytest.raises(ConfigInvalid):
                operator.write(path, b"rejected", if_not_changed=observed)
            with pytest.raises(ConfigInvalid):
                operator.open(path, "wb", if_not_changed=observed)
            assert operator.read(path) == b"first"
            return

        name, value = conflict
        if not getattr(cap, f"write_with_{name}"):
            with pytest.raises(Unsupported, match=name):
                operator.write(path, b"rejected", if_not_changed=observed)
            assert operator.read(path) == b"first"
            return

        with pytest.raises(ConditionNotMatch):
            operator.open(path, "wb", if_not_changed=observed, **{name: value})
        if name == "if_version_match" and not cap.write_with_if_match:
            with pytest.raises(Unsupported, match="if_match"):
                operator.open(path, "wb", if_not_changed=observed, if_match='"other"')
        assert operator.read(path) == b"first"

        with operator.open(path, "wb", if_not_changed=observed) as file:
            file.write(b"second")
        with pytest.raises(ConditionNotMatch):
            operator.write(path, b"rejected", if_not_changed=observed)
        assert operator.read(path) == b"second"
    finally:
        operator.delete(path)


@pytest.mark.need_capability("write", "read", "stat", "delete")
@pytest.mark.asyncio
async def test_async_write_if_not_changed(async_operator):
    path = f"test_async_write_if_not_changed_{uuid4()}.txt"
    await async_operator.write(path, b"first")
    try:
        observed = await async_operator.stat(path)
        cap = async_operator.capability()
        conflict = conflicting_write_condition(observed, cap)
        if conflict is None:
            with pytest.raises(ConfigInvalid):
                await async_operator.write(path, b"rejected", if_not_changed=observed)
            with pytest.raises(ConfigInvalid):
                await async_operator.open(path, "wb", if_not_changed=observed)
            assert await async_operator.read(path) == b"first"
            return

        name, value = conflict
        if not getattr(cap, f"write_with_{name}"):
            with pytest.raises(Unsupported, match=name):
                await async_operator.write(path, b"rejected", if_not_changed=observed)
            assert await async_operator.read(path) == b"first"
            return

        with pytest.raises(ConditionNotMatch, match="conflict"):
            await async_operator.write(
                path, b"rejected", if_not_changed=observed, **{name: value}
            )
        if name == "if_version_match" and not cap.write_with_if_match:
            with pytest.raises(Unsupported, match="if_match"):
                await async_operator.write(
                    path, b"rejected", if_not_changed=observed, if_match='"other"'
                )
        assert await async_operator.read(path) == b"first"

        await async_operator.write(path, b"second", if_not_changed=observed)
        with pytest.raises(ConditionNotMatch):
            await async_operator.write(path, b"rejected", if_not_changed=observed)
        assert await async_operator.read(path) == b"second"
    finally:
        await async_operator.delete(path)
