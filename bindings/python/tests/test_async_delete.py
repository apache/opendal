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

import os
from uuid import uuid4

import pytest

from opendal.exceptions import NotFound


@pytest.mark.asyncio
@pytest.mark.need_capability("read", "write", "delete", "list", "create_dir")
async def test_async_recursive_delete(service_name, operator, async_operator):
    parent = f"random_dir_{str(uuid4())}"
    excepted = [
        "x/",
        "x/y",
        "x/x/",
        "x/x/y",
        "x/x/x/",
        "x/x/x/y",
        "x/x/x/x/",
    ]
    await async_operator.write(f"{parent}/xy", b"keep")
    for path in excepted:
        if path.endswith("/"):
            await async_operator.create_dir(f"{parent}/{path}")
        else:
            await async_operator.write(f"{parent}/{path}", os.urandom(1024))
    assert await async_operator.delete(f"{parent}/x/", recursive=True) is None
    for path in excepted:
        if not path.endswith("/"):
            with pytest.raises(NotFound):
                await async_operator.read(f"{parent}/{path}")
    assert await async_operator.read(f"{parent}/xy") == b"keep"
    await async_operator.delete(f"{parent}/", recursive=True)


@pytest.mark.asyncio
@pytest.mark.need_capability("delete")
async def test_async_delete_nonexistent_is_idempotent(async_operator):
    missing = f"missing_{uuid4()}"
    assert await async_operator.delete(missing) is None


@pytest.mark.asyncio
@pytest.mark.need_capability("delete", "delete_with_recursive")
async def test_async_delete_recursive_nonexistent_is_idempotent(async_operator):
    missing = f"missing_{uuid4()}"
    assert await async_operator.delete(f"{missing}/", recursive=True) is None
