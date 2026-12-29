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


@pytest.mark.parametrize(
    "overrides",
    [
        "missing_equals",
        "unknown_cap=true",
        "read=maybe",
        "delete_max_size=abc",
    ],
)
def test_capability_override_layer_rejects_invalid_overrides(overrides):
    with pytest.raises(ConfigInvalid):
        opendal.layers.CapabilityOverrideLayer(overrides)


def test_capability_override_layer_sync():
    layer = opendal.layers.CapabilityOverrideLayer(
        "write_with_if_match=false,delete_max_size=42"
    )
    op = opendal.Operator("memory").layer(layer)
    cap = op.capability()
    assert cap.write_with_if_match is False
    assert cap.delete_max_size == 42

    op.write("test", b"hello")
    assert op.read("test") == b"hello"


@pytest.mark.asyncio
async def test_capability_override_layer_async():
    layer = opendal.layers.CapabilityOverrideLayer(
        "write_with_if_match=false,delete_max_size=42"
    )
    op = opendal.AsyncOperator("memory").layer(layer)
    cap = op.capability()
    assert cap.write_with_if_match is False
    assert cap.delete_max_size == 42

    await op.write("test", b"hello")
    assert await op.read("test") == b"hello"
