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


@pytest.mark.parametrize(
    ("path", "expected_mime"),
    [
        ("data.json", "application/json"),
        ("notes.txt", "text/plain"),
        ("noext", None),
    ],
)
def test_mime_guess_layer_sync(path, expected_mime):
    op = opendal.Operator("memory").layer(opendal.layers.MimeGuessLayer())
    op.write(path, b"payload")
    assert op.stat(path).content_type == expected_mime


def test_mime_guess_layer_preserves_explicit_content_type_sync():
    op = opendal.Operator("memory").layer(opendal.layers.MimeGuessLayer())
    op.write("data.json", b"{}", content_type="text/custom")
    assert op.stat("data.json").content_type == "text/custom"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("path", "expected_mime"),
    [
        ("data.json", "application/json"),
        ("notes.txt", "text/plain"),
        ("noext", None),
    ],
)
async def test_mime_guess_layer_async(path, expected_mime):
    op = opendal.AsyncOperator("memory").layer(opendal.layers.MimeGuessLayer())
    await op.write(path, b"payload")
    assert (await op.stat(path)).content_type == expected_mime


@pytest.mark.asyncio
async def test_mime_guess_layer_preserves_explicit_content_type_async():
    op = opendal.AsyncOperator("memory").layer(opendal.layers.MimeGuessLayer())
    await op.write("data.json", b"{}", content_type="text/custom")
    assert (await op.stat("data.json")).content_type == "text/custom"
