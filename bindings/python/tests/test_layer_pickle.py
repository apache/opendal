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

import asyncio
import copy
import multiprocessing
import pickle

import pytest

import opendal
from opendal import layers
from opendal.exceptions import Unexpected


def round_trip(value):
    return pickle.loads(pickle.dumps(value))


@pytest.mark.parametrize("restore", [copy.copy, copy.deepcopy, round_trip])
@pytest.mark.parametrize("factory", [opendal.Operator, opendal.AsyncOperator])
def test_replay_after_uri_layers(factory, restore):
    base = factory.from_uri(
        "memory:///?layers=capability_override&layer.capability_override.overrides=read=false,shared=true"
    )
    op = (
        base.layer(layers.CapabilityOverrideLayer("read=false,delete=false"))
        .layer(layers.CapabilityOverrideLayer("read=true"))
        .layer(layers.MimeGuessLayer())
    )
    if isinstance(op, opendal.Operator):
        op = op.to_async_operator().to_operator()
    else:
        op = op.to_operator().to_async_operator()
    restored = restore(op)
    assert type(restored) is factory
    assert restored.hints().shared
    assert restored.capability().read
    assert not restored.capability().delete
    assert not base.capability().read
    if isinstance(restored, opendal.AsyncOperator):
        restored = restored.to_operator()
    restored.write("index.html", b"content")
    assert restored.stat("index.html").content_type == "text/html"


def limited_pair():
    limit = layers.ConcurrentLimitLayer(1)
    owner = opendal.Operator("memory").layer(limit)
    peer = (
        opendal.AsyncOperator("memory")
        .layer(limit)
        .layer(layers.TimeoutLayer(timeout=0.1))
    )
    return owner, peer


def hold_permit(owner):
    # A non-exhausted list holds its permit until the iterator is dropped.
    owner.write("first", b"1")
    owner.write("second", b"2")
    entries = owner.list("")
    next(entries)
    return entries


async def check_shared_limit(peer):
    with pytest.raises(Unexpected, match="operation timeout"):
        await asyncio.wait_for(peer.exists("missing"), timeout=3)


def check_fresh_pair(owner, peer):
    assert not owner.layer(layers.TimeoutLayer(timeout=1)).exists("first")
    entries = hold_permit(owner)
    asyncio.run(check_shared_limit(peer))
    del entries
    assert not peer.to_operator().exists("missing")


def test_concurrent_limit_layer_default_pickle():
    restored = round_trip(layers.ConcurrentLimitLayer(10))
    assert restored.__reduce__() == (layers.ConcurrentLimitLayer, (10,))


def test_concurrent_limit_layer_pickle_preserves_list_permits_only():
    restored = round_trip(layers.ConcurrentLimitLayer(1, list_permits=4))
    assert restored.__reduce__() == (layers.ConcurrentLimitLayer, (1, None, None, 4))


def test_concurrent_limit_layer_pickle_preserves_permits():
    layer = layers.ConcurrentLimitLayer(
        1, read_permits=2, write_permits=3, list_permits=4
    )
    restored = round_trip(layer)
    assert restored.__reduce__() == (layers.ConcurrentLimitLayer, (1, 2, 3, 4))

    op = opendal.Operator("memory").layer(restored)
    entries = hold_permit(op)
    assert op.layer(layers.TimeoutLayer(timeout=1)).exists("first")
    del entries


@pytest.mark.parametrize("restore", [copy.deepcopy, round_trip])
def test_shared_limit_per_batch(restore):
    owner, peer = limited_pair()
    entries = hold_permit(owner)
    asyncio.run(check_shared_limit(copy.copy(peer)))
    check_fresh_pair(*restore((owner, peer)))
    del entries


def test_spawn_has_independent_permits():
    owner, peer = limited_pair()
    entries = hold_permit(owner)
    worker = multiprocessing.get_context("spawn").Process(
        target=check_fresh_pair, args=(owner, peer)
    )
    worker.start()
    try:
        worker.join(15)
        assert worker.exitcode == 0
    finally:
        if worker.is_alive():
            worker.kill()
            worker.join()
        del entries


@pytest.mark.parametrize(
    ("name", "factory"),
    [
        ("_reconstruct_operator", opendal.Operator),
        ("_reconstruct_async_operator", opendal.AsyncOperator),
    ],
)
def test_legacy_pickle_and_unknown_layer(name, factory):
    # Protocol 0 references the old module symbol and supplies just (scheme, map).
    payload = f"copendal._opendal\n{name}\n(Vmemory\n(dtR.".encode()
    restored = pickle.loads(payload)
    assert type(restored) is factory
    assert restored.capability().read
    with pytest.raises(TypeError) as error:
        getattr(opendal._opendal, name)(
            "memory", {"secret": "sensitive"}, [layers.MimeGuessLayer(), "unknown"]
        )
    assert "sensitive" not in str(error.value)


@pytest.mark.parametrize(
    "name", ["_reconstruct_operator", "_reconstruct_async_operator"]
)
@pytest.mark.parametrize(
    ("base", "options", "provider", "region", "host"),
    [
        (
            "minio",
            {"bucket": "bucket", "endpoint": "https://minio.test"},
            "minio",
            "auto",
            "minio.test",
        ),
        (
            "oss-s3://bucket/prefix?region=cn-hangzhou",
            {},
            "oss",
            "cn-hangzhou",
            "bucket.s3.oss-cn-hangzhou.aliyuncs.com",
        ),
        (
            "spaces://bucket?datacenter=lon1",
            {"region": "custom"},
            "spaces",
            "custom",
            "bucket.lon1.digitaloceanspaces.com",
        ),
        ("tigris://bucket", {}, "custom", "auto", "bucket.t3.storage.dev"),
        (
            "gcs-s3://bucket",
            {"endpoint": "", "region": ""},
            "custom",
            "auto",
            "storage.googleapis.com",
        ),
        (
            "tigris://bucket?region=override&endpoint=https%3A%2F%2Foverride.test",
            {"region": "", "endpoint": "", "enable_virtual_host_style": ""},
            "custom",
            "auto",
            "bucket.t3.storage.dev",
        ),
        (
            "tigris://bucket",
            {
                "region": "west",
                "endpoint": "https://gateway.test",
                "enable_virtual_host_style": "false",
            },
            "custom",
            "west",
            "gateway.test",
        ),
        (
            "spaces://bucket?datacenter=lon1&endpoint=&region=",
            {},
            "spaces",
            "us-east-1",
            "bucket.lon1.digitaloceanspaces.com",
        ),
        (
            "spaces://bucket",
            {"endpoint": "https://gateway.test", "datacenter": "", "region": ""},
            "spaces",
            "us-east-1",
            "bucket.gateway.test",
        ),
        (
            "hetzner://bucket?location=fsn1&region=&endpoint=",
            {},
            "hetzner",
            "fsn1",
            "bucket.fsn1.your-objectstorage.com",
        ),
        (
            "hetzner://bucket?location=fsn1&region=custom&endpoint=",
            {},
            "hetzner",
            "custom",
            "bucket.fsn1.your-objectstorage.com",
        ),
        (
            "hetzner://bucket?location=&region=west",
            {"endpoint": "https://gateway.test"},
            "hetzner",
            "west",
            "bucket.gateway.test",
        ),
        (
            "ibm-cos://bucket?region=",
            {"endpoint": "https://gateway.test"},
            "custom",
            "us-standard",
            "gateway.test",
        ),
        (
            "akamai://bucket?region=&enable_virtual_host_style=",
            {"endpoint": "https://gateway.test"},
            "custom",
            "us-east-1",
            "bucket.gateway.test",
        ),
        (
            "neon://bucket?region=",
            {"endpoint": "HTTPS://br-example.storage.c-6.us-east-2.aws.neon.tech"},
            "custom",
            "us-east-2",
            "br-example.storage.c-6.us-east-2.aws.neon.tech",
        ),
    ],
)
def test_legacy_s3_presets(name, base, options, provider, region, host):
    from urllib.parse import parse_qs, urlsplit

    restored = getattr(opendal._opendal, name)(
        base, options | {"access_key_id": "access", "secret_access_key": "secret"}
    )
    restored = round_trip(restored)
    actual_scheme, config = restored.__reduce__()[1]
    assert actual_scheme == "s3"
    assert config["provider"] == provider
    if isinstance(restored, opendal.AsyncOperator):
        restored = restored.to_operator()
    url = urlsplit(restored.presign_read("file", 60).url)
    assert url.hostname == host
    assert parse_qs(url.query)["X-Amz-Credential"][0].split("/")[2] == region
