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

import pytest

import opendal
from opendal.exceptions import ConfigInvalid


def test_concurrent_limit_layer_rejects_zero():
    with pytest.raises(ConfigInvalid):
        opendal.layers.ConcurrentLimitLayer(0)


@pytest.mark.parametrize("name", ["read_permits", "write_permits", "list_permits"])
def test_concurrent_limit_layer_rejects_zero_permits(name):
    with pytest.raises(ConfigInvalid, match=name):
        opendal.layers.ConcurrentLimitLayer(10, **{name: 0})


@pytest.mark.parametrize("list_permits", [None, 1])
def test_concurrent_limit_layer_allows_io_during_listing(list_permits):
    layer = opendal.layers.ConcurrentLimitLayer(
        1, read_permits=2, write_permits=3, list_permits=list_permits
    )
    op = (
        opendal.Operator("memory")
        .layer(layer)
        .layer(opendal.layers.TimeoutLayer(timeout=1, io_timeout=1))
    )
    op.write("first", b"1")
    op.write("second", b"2")

    # Without a dedicated list limit, the iterator holds the only default permit.
    entries = iter(op.list(""))
    next(entries)
    op.write("third", b"3")
    assert op.read("third") == b"3"
    del entries


def test_concurrent_limit_layer_allows_sync_operations():
    op = opendal.Operator("memory").layer(opendal.layers.ConcurrentLimitLayer(1))
    op.write("test", b"hello")
    assert op.read("test") == b"hello"


@pytest.mark.asyncio
async def test_concurrent_limit_layer_allows_async_operations():
    op = opendal.AsyncOperator("memory").layer(opendal.layers.ConcurrentLimitLayer(1))
    await op.write("test", b"hello")
    assert await op.read("test") == b"hello"
