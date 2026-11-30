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

# pyright: strict, reportUnnecessaryTypeIgnoreComment=true

from datetime import timedelta
from typing import assert_type

from opendal import AsyncOperator, Operator
from opendal.config import (
    ConcurrentLimitLayerConfig,
    ContextConfig,
    HttpContextConfig,
    LayerConfig,
    LoggingLayerConfig,
    MimeGuessLayerConfig,
    RetryLayerConfig,
    S3Config,
    TimeoutLayerConfig,
)

service = S3Config(scheme="s3", bucket="bucket")
context = ContextConfig(
    http=HttpContextConfig(
        proxy="http://127.0.0.1:7890",
        no_proxy=["localhost", ".internal"],
        connect_timeout=timedelta(seconds=1),
    )
)
layers: list[LayerConfig] = [
    ConcurrentLimitLayerConfig(name="concurrent_limit", permits=2),
    LoggingLayerConfig(name="logging"),
    MimeGuessLayerConfig(name="mime_guess"),
    RetryLayerConfig(name="retry", factor=1.5),
    TimeoutLayerConfig(name="timeout", io_timeout=timedelta(seconds=1)),
]
assert_type(
    Operator.from_config(config=service, context=context, layers=layers), Operator
)
assert_type(
    AsyncOperator.from_config(
        service,
        context={"http": {"proxy": "http://127.0.0.1:7890"}},
        layers=({"name": "retry", "factor": 2},),
    ),
    AsyncOperator,
)

Operator.from_config(service, context)  # type: ignore
Operator.from_config(service, context={"http": {"prox": "bad-key"}})  # type: ignore
AsyncOperator.from_config(service, layers=[{"name": "concurrent_limit"}])  # type: ignore
AsyncOperator.from_config(service, layers=[{"name": "retry", "factor": "1.5"}])  # type: ignore
AsyncOperator.from_config(service, layers=[{"name": "throttle"}])  # type: ignore


def open_with_optional_write_options(
    op: Operator, ttl: timedelta | None, lang: str | None
) -> None:
    op.open("page", "wb", expires=ttl, content_language=lang).close()
    op.open("page", "wb", expires=5)  # type: ignore


async def async_open_with_optional_write_options(
    op: AsyncOperator, ttl: timedelta | None, lang: str | None
) -> None:
    await (await op.open("page", "wb", expires=ttl, content_language=lang)).close()
    await op.open("page", "wb", content_language=1)  # type: ignore


def call_with_optional_new_options(
    op: Operator, *, stale: bool, version: str | None, hint: int | None
) -> None:
    meta = op.stat("page") if stale else None
    op.open("page", "rb", if_version_match=version, content_length_hint=hint).close()
    op.open("page", "wb", if_not_changed=meta, if_version_not_match=version).close()
    op.open("page", "wb", if_not_changed="etag")  # type: ignore
    op.open("page", "rb", limit=None).close()
    op.open("page", "rb", limit=4)  # type: ignore
    op.delete_many(["a", ("b", {"if_not_changed": meta}), ("c", {"version": "v1"})])
    op.delete_many([("b", {"if_mach": "etag"})])  # type: ignore
    op.restore("page", version=version, if_not_exists=None)


async def async_call_with_optional_new_options(
    op: AsyncOperator, *, stale: bool, version: str | None, hint: int | None
) -> None:
    meta = await op.stat("page") if stale else None
    file = await op.open(
        "page", "rb", if_version_match=version, content_length_hint=hint
    )
    await file.close()
    file = await op.open(
        "page", "wb", if_not_changed=meta, if_version_not_match=version
    )
    await file.close()
    await (await op.open("page", "wb", limit=None)).close()
    await op.open("page", "rb", limit=4)  # type: ignore
    await op.delete_many([("b", {"if_none_match": version})], concurrent=None)
    await op.restore("page", version=version, if_not_exists=None)
