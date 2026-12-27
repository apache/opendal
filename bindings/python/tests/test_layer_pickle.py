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
