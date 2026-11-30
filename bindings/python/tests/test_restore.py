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


@pytest.mark.need_capability("write", "read", "stat", "delete")
def test_sync_restore(operator):
    path = f"test_restore_{uuid4()}.txt"
    operator.write(path, b"first")
    first = operator.stat(path).version
    operator.write(path, b"second")
    try:
        with pytest.raises(ConfigInvalid, match="version"):
            operator.restore(path, if_not_exists=True)
        cap = operator.capability()
        if not cap.restore:
            with pytest.raises(Unsupported):
                operator.restore(path)
        elif cap.restore_with_version and first is not None:
            assert operator.restore(path, version=first) is None
            assert operator.read(path) == b"first"
            if cap.restore_with_if_not_exists:
                with pytest.raises(ConditionNotMatch):
                    operator.restore(path, version=first, if_not_exists=True)
                operator.delete(path)
                operator.restore(path, version=first, if_not_exists=True)
                assert operator.read(path) == b"first"
    finally:
        operator.delete(path)


@pytest.mark.asyncio
@pytest.mark.need_capability("write", "read", "stat", "delete")
async def test_async_restore(async_operator):
    path = f"test_async_restore_{uuid4()}.txt"
    await async_operator.write(path, b"first")
    first = (await async_operator.stat(path)).version
    await async_operator.write(path, b"second")
    try:
        with pytest.raises(ConfigInvalid, match="version"):
            await async_operator.restore(path, if_not_exists=True)
        cap = async_operator.capability()
        if not cap.restore:
            with pytest.raises(Unsupported):
                await async_operator.restore(path)
        elif cap.restore_with_version and first is not None:
            assert await async_operator.restore(path, version=first) is None
            assert await async_operator.read(path) == b"first"
            if cap.restore_with_if_not_exists:
                with pytest.raises(ConditionNotMatch):
                    await async_operator.restore(
                        path, version=first, if_not_exists=True
                    )
                await async_operator.delete(path)
                await async_operator.restore(path, version=first, if_not_exists=True)
                assert await async_operator.read(path) == b"first"
    finally:
        await async_operator.delete(path)
