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


@pytest.mark.asyncio
@pytest.mark.need_capability("read", "write", "delete", "list", "create_dir")
async def test_async_exists(service_name, operator, async_operator):
    content = os.urandom(1024)
    target = f"random_{str(uuid4())}"
    await async_operator.write(target, content)
    assert await async_operator.exists(target)
    assert not await async_operator.exists(target + "1")


@pytest.mark.asyncio
@pytest.mark.need_capability("create_dir", "delete")
async def test_async_exists_dir_marker(async_operator):
    dir_path = f"dir_{uuid4()}/"
    assert not await async_operator.exists(dir_path)
    await async_operator.create_dir(dir_path)
    try:
        assert await async_operator.exists(dir_path)
    finally:
        await async_operator.delete(dir_path)
    assert not await async_operator.exists(dir_path)
