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

"""GCS persists compose presentation headers that are best-effort elsewhere."""

from uuid import uuid4

import pytest


@pytest.fixture(autouse=True)
def require_gcs(service_name):
    if service_name != "gcs":
        pytest.skip("requires the GCS setup")


@pytest.mark.asyncio
@pytest.mark.need_capability(
    "write",
    "compose",
    "stat",
    "delete",
    "compose_with_user_metadata",
    "compose_with_source_version",
)
async def test_gcs_compose_content_type(operator, async_operator):
    prefix = f"test_gcs_compose_{uuid4()}/"
    source, sync, asynchronous = prefix + "source", prefix + "sync", prefix + "async"
    operator.write(source, b"data")
    try:
        sources = [source, {"path": source, "version": operator.stat(source).version}]
        options = {"content_type": "text/plain", "user_metadata": {"key": "value"}}
        operator.compose(sources, sync, **options)
        assert operator.stat(sync).content_type == "text/plain"
        await async_operator.compose(sources, asynchronous, **options)
        assert (await async_operator.stat(asynchronous)).content_type == "text/plain"
    finally:
        for path in (source, sync, asynchronous):
            operator.delete(path)
