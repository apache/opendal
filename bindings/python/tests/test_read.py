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
import io
import os
import sys
from datetime import timedelta
from pathlib import Path
from random import choices, randint
from uuid import uuid4

import pytest

import opendal
from opendal.exceptions import (
    ConditionNotMatch,
    ConfigInvalid,
    NotFound,
    RangeNotSatisfied,
    Unsupported,
)

VERSION_CONDITIONS = ("if_version_match", "if_version_not_match")


class _IndexSize:
    def __init__(self, size: int) -> None:
        self.size = size

    def __index__(self) -> int:
        return self.size


@pytest.mark.need_capability("read", "write", "delete")
def test_sync_read(service_name, operator, async_operator):
    size = randint(1, 1024)
    filename = f"random_file_{str(uuid4())}"
    content = os.urandom(size)
    operator.write(filename, content)

    read_content = operator.read(filename)
    assert read_content is not None
    assert read_content == content

    operator.delete(filename)


@pytest.mark.need_capability("read", "write", "delete")
def test_sync_reader(service_name, operator, async_operator):
    size = randint(1, 1024)
    filename = f"random_file_{str(uuid4())}"
    content = os.urandom(size)
    operator.write(filename, content)

    with operator.open(filename, "rb") as reader:
        assert reader.readable()
        assert not reader.writable()
        assert not reader.closed

        read_content = reader.read()
        assert read_content is not None
        assert read_content == content

    with operator.open(filename, "rb") as reader:
        read_content = bytearray()
        while True:
            chunk = reader.read(size + 1)
            if not chunk:
                break
            read_content.extend(chunk)

        read_content = bytes(read_content)
        assert read_content is not None
        assert read_content == content

    buf = bytearray(1)
    with operator.open(filename, "rb") as reader:
        reader.readinto(buf)
        assert buf == content[:1]

    range_start = randint(0, len(content) - 1)
    range_end = randint(range_start, len(content) - 1)

    with operator.open(
        filename, "rb", offset=range_start, size=range_end - range_start
    ) as reader:
        assert reader.readable()
        assert not reader.writable()
        assert not reader.closed

        read_content = reader.read()
        assert read_content is not None
        assert read_content == content[range_start:range_end]

    operator.delete(filename)


@pytest.mark.need_capability("read", "write", "delete")
def test_sync_reader_read_sizes(operator):
    filename = f"random_file_{str(uuid4())}"
    content = b"hello,\nworld"
    operator.write(filename, content)

    with operator.open(filename, "rb") as reader:
        assert reader.seekable()
        assert reader.read(0) == b""
        assert reader.tell() == 0
        assert reader.read(5) == b"hello"
        assert reader.tell() == 5
        assert reader.read(1024) == b",\nworld"
        assert reader.read(1) == b""
        reader.seek(2)
        assert reader.read() == b"llo,\nworld"
        with pytest.raises(OverflowError):
            reader.read(2 * (sys.maxsize + 1))
        for size in (None, sys.maxsize + 1, -1, -(2**256), _IndexSize(-(2**256))):
            reader.seek(2)
            assert reader.read(size) == b"llo,\nworld"
        reader.seek(2)
        assert reader.read(_IndexSize(3)) == b"llo"

    with pytest.raises(ValueError, match="closed file"):
        reader.tell()
    assert not reader.seekable()
    with pytest.raises(OSError, match="not supported"):
        reader.seek(-1)
    operator.delete(filename)


@pytest.mark.need_capability("read", "write", "delete")
def test_sync_reader_rejects_negative_seek_set(operator):
    filename = f"random_file_{str(uuid4())}"
    operator.write(filename, b"0123456789")

    try:
        with operator.open(filename, "rb") as reader:
            assert reader.seek(3) == 3
            with pytest.raises(ValueError, match="negative seek value -1"):
                reader.seek(-1, 0)
            assert reader.tell() == 3
            with pytest.raises(ValueError, match="negative seek value -1"):
                reader.seek(-1)
            assert reader.tell() == 3

            assert reader.read() == b"3456789"
    finally:
        operator.delete(filename)


@pytest.mark.need_capability("read", "write", "delete")
def test_sync_reader_readline(service_name, operator, async_operator):
    size = randint(1, 1024)
    lines = randint(1, min(100, size))
    filename = f"random_file_{str(uuid4())}"
    content = bytearray(os.urandom(size))

    for idx in choices(range(size), k=lines):
        content[idx] = ord("\n")
    operator.write(filename, content)

    line_contents = io.BytesIO(content).readlines()
    i = 0

    with operator.open(filename, "rb") as reader:
        assert reader.readable()
        assert not reader.writable()
        assert not reader.closed

        while (read_content := reader.readline()) != b"":
            assert read_content is not None
            assert read_content == line_contents[i]
            i += 1

    operator.delete(filename)


@pytest.mark.need_capability("read", "write", "delete")
def test_sync_reader_readline_with_size(operator):
    filename = f"random_file_{str(uuid4())}"
    content = b"alpha\nbeta\ngamma"
    operator.write(filename, content)

    expected = io.BytesIO(content)
    with operator.open(filename, "rb") as reader:
        for size in [3, 10, 0, 5, 2, 10, 10]:
            assert reader.readline(size) == expected.readline(size)
        reader.seek(3)
        assert reader.readline(None) == b"ha\n"
        assert reader.readline(-1) == b"beta\n"
        reader.seek(0)
        assert reader.readline(_IndexSize(3)) == b"alp"
        assert reader.readline(_IndexSize(-(2**256))) == b"ha\n"

    operator.delete(filename)


@pytest.mark.asyncio
@pytest.mark.need_capability("read", "write", "delete")
async def test_async_read(service_name, operator, async_operator):
    size = randint(1, 1024)
    filename = f"random_file_{str(uuid4())}"
    content = os.urandom(size)
    await async_operator.write(filename, content)

    read_content = await async_operator.read(filename)
    assert read_content is not None
    assert read_content == content

    await async_operator.delete(filename)


@pytest.mark.asyncio
@pytest.mark.need_capability("read", "write", "delete")
async def test_async_read_path(service_name, operator, async_operator):
    size = randint(1, 1024)
    filename = Path(f"random_file_{str(uuid4())}")
    content = os.urandom(size)
    await async_operator.write(filename, content)

    read_content = await async_operator.read(filename)
    assert read_content is not None
    assert read_content == content

    await async_operator.delete(filename)


@pytest.mark.asyncio
@pytest.mark.need_capability("read", "write", "delete")
async def test_async_reader(service_name, operator, async_operator):
    size = randint(1, 1024)
    filename = f"random_file_{str(uuid4())}"
    content = os.urandom(size)
    await async_operator.write(filename, content)

    async with await async_operator.open(filename, "rb") as reader:
        assert await reader.readable()
        assert not await reader.writable()
        assert not await reader.closed

        read_content = await reader.read()
        assert read_content is not None
        assert read_content == content

    async with await async_operator.open(filename, "rb") as reader:
        read_content = bytearray()
        while True:
            chunk = await reader.read(size + 1)
            if not chunk:
                break
            read_content.extend(chunk)

        read_content = bytes(read_content)
        assert read_content is not None
        assert read_content == content

    range_start = randint(0, len(content) - 1)
    range_end = randint(range_start, len(content) - 1)

    async with await async_operator.open(
        filename, "rb", offset=range_start, size=range_end - range_start
    ) as reader:
        assert await reader.readable()
        assert not await reader.writable()
        assert not await reader.closed

        read_content = await reader.read()
        assert read_content is not None
        assert read_content == content[range_start:range_end]

    await async_operator.delete(filename)


@pytest.mark.asyncio
@pytest.mark.need_capability("read", "write", "delete")
async def test_async_reader_read_sizes(async_operator):
    filename = f"random_file_{str(uuid4())}"
    content = b"hello,\nworld"
    await async_operator.write(filename, content)

    async with await async_operator.open(filename, "rb") as reader:
        assert await reader.seekable()
        assert await reader.read(0) == b""
        assert await reader.tell() == 0
        assert await reader.read(5) == b"hello"
        assert await reader.tell() == 5
        assert await reader.read(1024) == b",\nworld"
        assert await reader.read(1) == b""
        await reader.seek(2)
        assert await reader.read() == b"llo,\nworld"
        for size in (None, -1, _IndexSize(-(2**256))):
            await reader.seek(2)
            assert await reader.read(size) == b"llo,\nworld"
        await reader.seek(2)
        assert await reader.read(_IndexSize(3)) == b"llo"

    with pytest.raises(ValueError, match="closed file"):
        await reader.tell()
    assert not await reader.seekable()
    await async_operator.delete(filename)


@pytest.mark.asyncio
@pytest.mark.need_capability("read", "write", "delete")
async def test_async_reader_rejects_negative_seek_set(async_operator):
    filename = f"random_file_{str(uuid4())}"
    await async_operator.write(filename, b"0123456789")

    try:
        async with await async_operator.open(filename, "rb") as reader:
            assert await reader.seek(3) == 3
            with pytest.raises(ValueError, match="negative seek value -1"):
                await reader.seek(-1, 0)
            assert await reader.tell() == 3
            with pytest.raises(ValueError, match="negative seek value -1"):
                await reader.seek(-1)
            assert await reader.tell() == 3

            assert await reader.read() == b"3456789"
    finally:
        await async_operator.delete(filename)


@pytest.mark.asyncio
async def test_async_reader_read_buffered_coalesces_chunks():
    operator = opendal.AsyncOperator("memory")
    await operator.write("object", b"0123456789")

    async with await operator.open("object", "rb", chunk=2) as reader:
        assert await reader.read(5) == b"01"
        assert await reader.read_buffered(5) == b"23456"
        assert await reader.tell() == 7
        assert await reader.read_buffered(5) == b"789"
        assert await reader.read_buffered(5) == b""


@pytest.mark.asyncio
@pytest.mark.need_capability("read", "write", "delete")
async def test_async_reader_read_buffered_range(async_operator):
    filename = f"read_buffered_{uuid4()}"
    await async_operator.write(filename, b"0123456789")
    try:
        async with await async_operator.open(
            filename, "rb", offset=2, size=5
        ) as reader:
            with pytest.raises(OverflowError):
                reader.read_buffered(-1)
            assert await reader.read_buffered(0) == b""
            assert await reader.tell() == 0
            assert await reader.read_buffered(2) == b"23"
            assert await reader.tell() == 2
            assert await reader.seek(-1, 1) == 1
            assert await reader.seek(-2, 2) == 3
            assert await reader.read_buffered(32) == b"56"
            assert await reader.tell() == 5
            assert await reader.read_buffered(32) == b""
            assert await reader.tell() == 5

        with pytest.raises(OSError, match="closed file"):
            await reader.read_buffered(1)
    finally:
        await async_operator.delete(filename)


@pytest.mark.asyncio
@pytest.mark.need_capability("read", "write", "delete")
async def test_async_reader_without_context(service_name, operator, async_operator):
    size = randint(1, 1024)
    filename = f"random_file_{str(uuid4())}"
    content = os.urandom(size)
    await async_operator.write(filename, content)

    reader = await async_operator.open(filename, "rb")
    read_content = await reader.read()
    assert read_content is not None
    assert read_content == content
    assert await reader.__aexit__(None, None, None) is None
    assert await reader.closed

    await async_operator.delete(filename)


@pytest.mark.need_capability("read", "write", "delete", "stat")
def test_sync_read_stat(service_name, operator, async_operator):
    size = randint(1, 1024)
    filename = f"random_file_{str(uuid4())}"
    content = os.urandom(size)
    operator.write(filename, content)

    metadata = operator.stat(filename)
    assert metadata is not None
    assert metadata.content_length == len(content)
    assert metadata.mode.is_file()

    operator.delete(filename)


@pytest.mark.asyncio
@pytest.mark.need_capability("read", "write", "delete", "stat")
async def test_async_read_stat(async_operator):
    size = randint(1, 1024)
    filename = f"random_file_{str(uuid4())}"
    content = os.urandom(size)
    await async_operator.write(filename, content)

    metadata = await async_operator.stat(filename)
    assert metadata is not None
    assert metadata.content_length == len(content)
    assert metadata.mode.is_file()

    await async_operator.delete(filename)


@pytest.mark.need_capability("read")
def test_sync_read_not_exists(service_name, operator, async_operator):
    with pytest.raises(NotFound):
        operator.read(str(uuid4()))


@pytest.mark.asyncio
@pytest.mark.need_capability("read")
async def test_async_read_not_exists(service_name, operator, async_operator):
    with pytest.raises(NotFound):
        await async_operator.read(str(uuid4()))


@pytest.mark.need_capability(
    "read",
    "write",
    "read_with_if_modified_since",
    "read_with_if_unmodified_since",
)
def test_sync_conditional_reads(service_name, operator):
    path = f"random_file_{str(uuid4())}"
    content = b"test data"
    operator.write(path, content)

    metadata = operator.stat(path)
    mod_time = metadata.last_modified
    assert mod_time is not None

    # Large delta: 1 minute earlier
    before = mod_time - timedelta(minutes=1)
    after = mod_time + timedelta(seconds=10)

    # Should succeed: file was modified after `before`
    assert operator.read(path, if_modified_since=before) == content

    # Should succeed: file was unmodified since `after`
    assert operator.read(path, if_unmodified_since=after) == content

    # Should fail: file was modified after `before`
    with pytest.raises(ConditionNotMatch):
        operator.read(path, if_unmodified_since=before)


@pytest.mark.need_capability("read", "write", "delete")
def test_sync_readinto_buffer_boundaries(operator):
    filename = f"readinto_{uuid4()}"
    operator.write(filename, b"abcdef")
    try:
        with operator.open(filename, "rb") as reader:
            with pytest.raises(OSError, match="not writable"):
                reader.readinto(b"readonly")
            with pytest.raises(OSError, match="not C contiguous"):
                reader.readinto(memoryview(bytearray(8))[::2])
            assert reader.tell() == 0
            assert reader.readinto(bytearray()) == 0
            assert reader.tell() == 0
            target = bytearray(b"??????????")
            assert reader.readinto(memoryview(target)[2:5]) == 3
            assert target == b"??abc?????"
            assert reader.tell() == 3
            assert reader.readinto(memoryview(target)[5:]) == 3
            assert target == b"??abcdef??"
            assert reader.tell() == 6
            assert reader.readinto(target) == 0
            assert target == b"??abcdef??"
    finally:
        operator.delete(filename)


@pytest.mark.need_capability("read", "write", "delete")
def test_sync_readinto_empty_buffers(operator):
    filename = f"readinto_empty_{uuid4()}"
    operator.write(filename, b"abcdef")
    try:
        with operator.open(filename, "rb") as reader:
            # Zero-length buffers may carry a NULL data pointer; `readinto`
            # must return 0 instead of panicking.
            assert reader.readinto(bytearray()) == 0
            assert reader.readinto(memoryview(bytearray(0))) == 0
            assert reader.tell() == 0

        with operator.open(filename, "rb") as reader:
            # A zero-length read at EOF also returns 0 without touching the
            # buffer pointer.
            reader.read()
            assert reader.readinto(bytearray(4)) == 0
    finally:
        operator.delete(filename)


@pytest.mark.need_capability("read", "write", "delete")
def test_sync_readinto_readonly_empty_buffer(operator):
    filename = f"readinto_empty_readonly_{uuid4()}"
    operator.write(filename, b"abcdef")
    try:
        with (
            operator.open(filename, "rb") as reader,
            pytest.raises(OSError, match="not writable"),
        ):
            # A zero-length but readonly buffer is still rejected.
            reader.readinto(memoryview(b""))
    finally:
        operator.delete(filename)


def test_sync_open_range_overflow_raises_range_not_satisfied():
    op = opendal.Operator("memory")
    op.write("test", b"hello")

    large_offset = (1 << 32) + 1024
    with op.open("test", "rb", offset=0, size=large_offset) as reader:
        assert reader.read(5) == b"hello"

    with (
        op.open("test", "rb", offset=large_offset, size=1024) as reader,
        pytest.raises(OSError, match="RangeNotSatisfied"),
    ):
        reader.read()

    with pytest.raises(RangeNotSatisfied):
        op.read("test", offset=large_offset, size=1024)

    with pytest.raises(RangeNotSatisfied):
        op.open("test", "rb", offset=(1 << 64) - 1, size=1)

    with pytest.raises(RangeNotSatisfied):
        op.open("test", "rb", offset=1, size=(1 << 64) - 1)

    with pytest.raises(RangeNotSatisfied):
        op.read("test", offset=(1 << 64) - 1, size=1)


@pytest.mark.asyncio
async def test_async_open_range_overflow_raises_range_not_satisfied():
    aop = opendal.AsyncOperator("memory")
    await aop.write("test", b"hello")

    large_offset = (1 << 32) + 1024
    async with await aop.open("test", "rb", offset=0, size=large_offset) as reader:
        assert await reader.read(5) == b"hello"

    async with await aop.open("test", "rb", offset=large_offset, size=1024) as reader:
        with pytest.raises(OSError, match="RangeNotSatisfied"):
            await reader.read()

    with pytest.raises(RangeNotSatisfied):
        await aop.read("test", offset=large_offset, size=1024)

    with pytest.raises(RangeNotSatisfied):
        await aop.open("test", "rb", offset=(1 << 64) - 1, size=1)

    with pytest.raises(RangeNotSatisfied):
        await aop.open("test", "rb", offset=1, size=(1 << 64) - 1)

    with pytest.raises(RangeNotSatisfied):
        await aop.read("test", offset=(1 << 64) - 1, size=1)


@pytest.mark.asyncio
async def test_async_file_reentrant_calls_do_not_raise_already_borrowed():
    aop = opendal.AsyncOperator("memory")
    await aop.write("test", b"abcdef")

    async with await aop.open("test", "rb") as reader:
        reentrant_tasks: list[asyncio.Future[int]] = []

        class ReentrantInt:
            def __index__(self) -> int:
                reentrant_tasks.append(asyncio.ensure_future(reader.tell()))
                return 3

        assert await reader.seek(ReentrantInt()) == 3
        assert await reentrant_tasks[0] in (0, 3)
        assert await reader.read() == b"def"

    loop = asyncio.get_running_loop()
    original_create_future = loop.create_future
    writer = await aop.open("reentrant_write", "wb")
    nested_calls: list[asyncio.Future[object]] = []
    entered = False

    def reentrant_create_future() -> asyncio.Future[object]:
        nonlocal entered
        if not entered:
            entered = True
            nested_calls.append(asyncio.ensure_future(writer.tell()))
            nested_calls.append(asyncio.ensure_future(writer.writable()))
        return original_create_future()

    loop.create_future = reentrant_create_future
    try:
        assert await writer.write(b"hello") == 5
        await asyncio.gather(*nested_calls)
        entered = False
        await writer.close()
    finally:
        loop.create_future = original_create_future
        await asyncio.gather(*nested_calls, return_exceptions=True)

    assert await aop.read("reentrant_write") == b"hello"


@pytest.mark.need_capability("read", "write", "delete")
def test_sync_read_with_limit(operator):
    path = f"random_file_{uuid4()}"
    operator.write(path, b"0123456789")
    try:
        assert operator.read(path, limit=4) == b"0123"
        assert operator.read(path, offset=8, limit=4) == b"89"
        assert operator.read(path, limit=0) == b""
        with pytest.raises(RangeNotSatisfied):
            operator.read(path, offset=10, limit=1)
        with pytest.raises(ConfigInvalid):
            operator.read(path, limit=4, chunk=2)
        with pytest.raises(ConfigInvalid):
            operator.read(path, limit=4, concurrent=2)
        with pytest.raises(ValueError, match="limit"):
            operator.read(path, limit=4, prefetch=1)
    finally:
        operator.delete(path)


@pytest.mark.asyncio
@pytest.mark.need_capability("read", "write", "delete")
async def test_async_read_with_limit(async_operator):
    path = f"random_file_{uuid4()}"
    await async_operator.write(path, b"0123456789")
    try:
        assert await async_operator.read(path, limit=4) == b"0123"
        assert await async_operator.read(path, offset=8, limit=4) == b"89"
        assert await async_operator.read(path, limit=0) == b""
        with pytest.raises(RangeNotSatisfied):
            await async_operator.read(path, offset=10, limit=1)
        with pytest.raises(ConfigInvalid):
            await async_operator.read(path, limit=4, chunk=2)
        with pytest.raises(ConfigInvalid):
            await async_operator.read(path, limit=4, concurrent=2)
        with pytest.raises(ValueError, match="limit"):
            await async_operator.read(path, limit=4, prefetch=1)
    finally:
        await async_operator.delete(path)


@pytest.mark.need_capability("read", "write", "delete")
def test_sync_read_plans_with_content_length_hint(operator):
    path = f"random_file_{uuid4()}"
    missing = f"random_file_{uuid4()}"
    operator.write(path, b"0123456789")
    try:
        # A chunked read without `size` plans its range from the hint
        # instead of a stat, so a short hint returns a short read.
        assert operator.read(path, chunk=4, content_length_hint=6) == b"012345"
        with operator.open(path, "rb", chunk=4, content_length_hint=6) as file:
            assert file.read() == b"012345"
        with pytest.raises(NotFound):
            operator.open(missing, "rb", chunk=4)
        file = operator.open(missing, "rb", chunk=4, content_length_hint=6)
        with pytest.raises(OSError, match="NotFound"):
            file.read()
    finally:
        operator.delete(path)


@pytest.mark.asyncio
@pytest.mark.need_capability("read", "write", "delete")
async def test_async_read_plans_with_content_length_hint(async_operator):
    path = f"random_file_{uuid4()}"
    missing = f"random_file_{uuid4()}"
    await async_operator.write(path, b"0123456789")
    try:
        read = await async_operator.read(path, chunk=4, content_length_hint=6)
        assert read == b"012345"
        file = await async_operator.open(path, "rb", chunk=4, content_length_hint=6)
        async with file:
            assert await file.read() == b"012345"
        with pytest.raises(NotFound):
            await async_operator.open(missing, "rb", chunk=4)
        file = await async_operator.open(missing, "rb", chunk=4, content_length_hint=6)
        with pytest.raises(OSError, match="NotFound"):
            await file.read()
    finally:
        await async_operator.delete(path)


@pytest.mark.need_capability("read", "write", "stat", "delete")
def test_sync_read_with_version_conditions(operator):
    path = f"random_file_{uuid4()}"
    operator.write(path, b"version conditions")
    try:
        cap = operator.capability()
        for name in VERSION_CONDITIONS:
            if not getattr(cap, f"read_with_{name}"):
                with pytest.raises(Unsupported, match=name):
                    operator.read(path, **{name: "1"})
                with pytest.raises(Unsupported, match=name):
                    operator.open(path, "rb", **{name: "1"})
        version = operator.stat(path).version
        if cap.read_with_if_version_match and version is not None:
            assert (
                operator.read(path, if_version_match=version) == b"version conditions"
            )
            with operator.open(path, "rb", if_version_match=version) as file:
                assert file.read() == b"version conditions"
            with pytest.raises(ConditionNotMatch):
                operator.read(path, if_version_match=f"{version}0")
        if cap.read_with_if_version_not_match and version is not None:
            with pytest.raises(ConditionNotMatch):
                operator.read(path, if_version_not_match=version)
            with (
                operator.open(path, "rb", if_version_not_match=version) as file,
                pytest.raises(OSError, match="ConditionNotMatch"),
            ):
                file.read()
    finally:
        operator.delete(path)


@pytest.mark.asyncio
@pytest.mark.need_capability("read", "write", "stat", "delete")
async def test_async_read_with_version_conditions(async_operator):
    path = f"random_file_{uuid4()}"
    await async_operator.write(path, b"version conditions")
    try:
        cap = async_operator.capability()
        for name in VERSION_CONDITIONS:
            if not getattr(cap, f"read_with_{name}"):
                with pytest.raises(Unsupported, match=name):
                    await async_operator.read(path, **{name: "1"})
                with pytest.raises(Unsupported, match=name):
                    await async_operator.open(path, "rb", **{name: "1"})
        version = (await async_operator.stat(path)).version
        if cap.read_with_if_version_match and version is not None:
            read = await async_operator.read(path, if_version_match=version)
            assert read == b"version conditions"
            with pytest.raises(ConditionNotMatch):
                await async_operator.read(path, if_version_match=f"{version}0")
        if cap.read_with_if_version_not_match and version is not None:
            with pytest.raises(ConditionNotMatch):
                await async_operator.read(path, if_version_not_match=version)
    finally:
        await async_operator.delete(path)
