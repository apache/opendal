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
import contextlib
from datetime import UTC, datetime, timedelta

import pytest

import opendal
from opendal.exceptions import ConditionNotMatch, Unsupported


@pytest.fixture
def local_operator(service_name, tmp_path):
    if service_name == "memory":
        return opendal.Operator("memory")
    if service_name == "fs":
        return opendal.Operator("fs", root=str(tmp_path))
    pytest.skip("requires the memory or fs service")


@pytest.fixture
def abortable_operator(local_operator, service_name, tmp_path):
    if service_name == "fs":
        staging = tmp_path / "staging"
        return opendal.Operator("fs", root=str(tmp_path), atomic_write_dir=str(staging))
    return local_operator


EXIT_OPTIONS = [
    pytest.param({}, 1, id="default"),
    pytest.param({"abort_on_error": True}, 0, id="abort_on_error"),
]


def _check_staged_files(tmp_path, expected_count: int) -> None:
    staging = tmp_path / "staging"
    if staging.is_dir():
        # Dropping the writer leaves the staged file. Aborting removes it.
        assert len(list(staging.iterdir())) == expected_count


def _failed_export(file, *, close=False) -> OSError:
    error = OSError("source failed")
    with pytest.raises(OSError, match="source failed") as caught, file:
        _write_then_fail(file, error, close=close)
    assert caught.value is error
    assert file.closed
    file.close()
    return error


def _write_then_fail(file, error, *, close: bool) -> None:
    file.write(b"partial")
    if close:
        file.close()
    raise error


@pytest.mark.parametrize(("options", "staged_count"), EXIT_OPTIONS)
def test_sync_exit_on_error(abortable_operator, tmp_path, options, staged_count):
    op = abortable_operator
    with op.open("data", "wb", **options) as file:
        file.write(b"original")
    _failed_export(op.open("data", "wb", chunk=4, **options))
    assert op.read("data") == b"original"
    _check_staged_files(tmp_path, staged_count)


@pytest.mark.asyncio
@pytest.mark.parametrize(("options", "staged_count"), EXIT_OPTIONS)
async def test_async_exit_on_cancellation(
    abortable_operator, tmp_path, options, staged_count
):
    op = abortable_operator.to_async_operator()
    async with await op.open("data", "wb", **options) as file:
        await file.write(b"original")
    file = await op.open("data", "wb", chunk=4, **options)

    async def export() -> None:
        async with file:
            await file.write(b"partial")
            task = asyncio.current_task()
            assert task is not None
            task.cancel()
            await asyncio.sleep(0)

    with pytest.raises(asyncio.CancelledError):
        await asyncio.create_task(export())
    assert await file.closed
    await file.close()
    assert await op.read("data") == b"original"
    _check_staged_files(tmp_path, staged_count)


def test_explicit_close_commits_before_error(local_operator):
    op = local_operator
    _failed_export(op.open("explicit", "wb", abort_on_error=True), close=True)
    assert op.read("explicit") == b"partial"


def test_sync_explicit_abort(abortable_operator, tmp_path):
    op = abortable_operator
    op.write("data", b"original")
    with op.open("data", "wb", chunk=4) as file:
        file.write(b"partial")
        file.abort()
        assert file.closed
        file.abort()
    _check_staged_files(tmp_path, 0)
    with op.open("data", "rb") as reader:
        with pytest.raises(OSError, match="read-only"):
            reader.abort()
        assert reader.read() == b"original"


@pytest.mark.asyncio
async def test_async_explicit_abort(abortable_operator, tmp_path):
    op = abortable_operator.to_async_operator()
    await op.write("data", b"original")
    async with await op.open("data", "wb", chunk=4) as file:
        await file.write(b"partial")
        await file.abort()
        assert await file.closed
        await file.abort()
    _check_staged_files(tmp_path, 0)
    async with await op.open("data", "rb") as reader:
        with pytest.raises(OSError, match="read-only"):
            await reader.abort()
        assert await reader.read() == b"original"


@pytest.mark.asyncio
async def test_unsupported_abort(local_operator, service_name):
    if service_name != "fs":
        pytest.skip("requires a filesystem writer without a staging directory")
    op = local_operator
    error = _failed_export(op.open("data", "wb", chunk=4, abort_on_error=True))
    assert not getattr(error, "__notes__", None)

    writer = op.open("data", "wb", chunk=4)
    writer.write(b"partial")
    with pytest.raises(Unsupported):
        writer.abort()
    assert writer.closed
    writer.close()

    error = OSError("async source failed")
    async_op = op.to_async_operator()
    file = await async_op.open("data", "wb", chunk=4, abort_on_error=True)

    async def export() -> None:
        async with file:
            await file.write(b"partial")
            raise error

    with pytest.raises(OSError, match="async source failed") as caught:
        await export()
    assert caught.value is error
    assert not getattr(error, "__notes__", None)
    assert await file.closed

    file = await async_op.open("data", "wb", chunk=4)
    await file.write(b"partial")
    with pytest.raises(Unsupported):
        await file.abort()
    assert await file.closed
    await file.close()


def test_abort_failure_preserves_source_error(
    abortable_operator, service_name, tmp_path
):
    if service_name != "fs":
        pytest.skip("requires a staged filesystem writer")
    file = abortable_operator.open("data", "wb", chunk=4, abort_on_error=True)
    error = OSError("source failed")

    def export() -> None:
        with file:
            file.write(b"partial")
            # Force remove_file to fail when abort tries to clean up.
            staged = next((tmp_path / "staging").iterdir())
            staged.rename(tmp_path / "moved")
            staged.mkdir()
            raise error

    with pytest.raises(OSError, match="source failed") as caught:
        export()
    assert caught.value is error
    assert "abort" in error.__notes__[0]
    assert file.closed


BINARY_MODES = [
    ("r", "w", "a"),
    ("rb", "wb", "ab"),
    ("br", "bw", "ba"),
]

APPEND_MODES = ["a", "ab", "ba"]

CREATE_MODES = ["x", "xb", "bx"]


@pytest.mark.parametrize(("read", "write", "append"), BINARY_MODES)
def test_sync_open_modes(local_operator, read, write, append):
    op = local_operator
    op.write("data", b"old contents")
    with op.open("data", write) as file:
        file.write(b"new")
    with op.open("data", read) as file:
        assert file.read() == b"new"

    if op.capability().write_can_append:
        with op.open("data", append) as file:
            file.write(b" data")
        assert op.read("data") == b"new data"
    else:
        with pytest.raises(Unsupported, match="append"):
            op.open("data", append)
        assert op.read("data") == b"new"


@pytest.mark.parametrize("mode", APPEND_MODES)
def test_sync_open_append_creates_file(local_operator, mode):
    op = local_operator
    if not op.capability().write_can_append:
        with pytest.raises(Unsupported, match="append"):
            op.open("created", mode)
        assert not op.exists("created")
        return

    with op.open("created", mode) as file:
        assert file.writable()
        assert not file.readable()
        assert not file.seekable()
        assert file.write(b"data") == 4
    assert op.read("created") == b"data"


@pytest.mark.parametrize("mode", CREATE_MODES)
def test_sync_open_create_mode(local_operator, mode):
    op = local_operator
    if not op.capability().write_with_if_not_exists:
        with pytest.raises(Unsupported, match="if_not_exists"):
            op.open("new", mode)
        assert not op.exists("new")
        return

    with op.open("new", mode) as file:
        assert file.writable()
        assert not file.readable()
        assert not file.seekable()
        assert file.write(b"first") == 5
    assert op.read("new") == b"first"

    with pytest.raises(ConditionNotMatch), op.open("new", mode) as file:
        file.write(b"second")
    assert op.read("new") == b"first"


def test_sync_open_create_existing_file_large_write(service_name, tmp_path):
    if service_name != "fs":
        pytest.skip("requires the fs service")
    op = opendal.Operator("fs", root=str(tmp_path))
    if not op.capability().write_with_if_not_exists:
        pytest.skip("requires write_with_if_not_exists")
    op.write("data", b"old contents")

    file = op.open("data", "xb", chunk=64 * 1024)
    try:
        with pytest.raises(ConditionNotMatch):
            file.write(b"new" * (100 * 1024))
        with pytest.raises(ConditionNotMatch):
            file.flush()
    finally:
        with contextlib.suppress(ConditionNotMatch):
            file.close()
    assert op.read("data") == b"old contents"


@pytest.mark.asyncio
@pytest.mark.parametrize(("read", "write", "append"), BINARY_MODES)
async def test_async_open_modes(local_operator, read, write, append):
    op = local_operator.to_async_operator()
    await op.write("data", b"old contents")
    async with await op.open("data", write) as file:
        await file.write(b"new")
    async with await op.open("data", read) as file:
        assert await file.read() == b"new"

    if op.capability().write_can_append:
        async with await op.open("data", append) as file:
            await file.write(b" data")
        assert await op.read("data") == b"new data"
    else:
        with pytest.raises(Unsupported, match="append"):
            await op.open("data", append)
        assert await op.read("data") == b"new"


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", APPEND_MODES)
async def test_async_open_append_creates_file(local_operator, mode):
    op = local_operator.to_async_operator()
    if not op.capability().write_can_append:
        with pytest.raises(Unsupported, match="append"):
            await op.open("created", mode)
        assert not await op.exists("created")
        return

    async with await op.open("created", mode) as file:
        assert await file.writable()
        assert not await file.readable()
        assert not await file.seekable()
        assert await file.write(b"data") == 4
    assert await op.read("created") == b"data"


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", CREATE_MODES)
async def test_async_open_create_mode(local_operator, mode):
    op = local_operator.to_async_operator()
    if not op.capability().write_with_if_not_exists:
        with pytest.raises(Unsupported, match="if_not_exists"):
            await op.open("new", mode)
        assert not await op.exists("new")
        return

    async with await op.open("new", mode) as file:
        assert await file.writable()
        assert not await file.readable()
        assert not await file.seekable()
        assert await file.write(b"first") == 5
    assert await op.read("new") == b"first"

    with pytest.raises(ConditionNotMatch):
        async with await op.open("new", mode) as file:
            await file.write(b"second")
    assert await op.read("new") == b"first"


@pytest.mark.asyncio
async def test_async_open_create_existing_file_large_write(service_name, tmp_path):
    if service_name != "fs":
        pytest.skip("requires the fs service")
    op = opendal.AsyncOperator("fs", root=str(tmp_path))
    if not op.capability().write_with_if_not_exists:
        pytest.skip("requires write_with_if_not_exists")
    await op.write("data", b"old contents")

    file = await op.open("data", "xb", chunk=64 * 1024)
    try:
        with pytest.raises(ConditionNotMatch):
            await file.write(b"new" * (100 * 1024))
    finally:
        with contextlib.suppress(ConditionNotMatch):
            await file.close()
    assert await op.read("data") == b"old contents"


INVALID_MODES = [
    "",
    "b",
    "t",
    "rt",
    "wt",
    "at",
    "xt",
    "tx",
    "rbt",
    "r+",
    "w+",
    "a+",
    "a+b",
    "x+",
    "xb+",
    "rw",
    "rr",
    "xx",
    "rbb",
    "rbz",
    "xbz",
    "rb\x00",
    " rb",
]


@pytest.mark.parametrize("mode", INVALID_MODES)
def test_sync_open_invalid_mode(local_operator, mode):
    with pytest.raises(ValueError, match="file mode"):
        local_operator.open("data", mode)


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", INVALID_MODES)
async def test_async_open_invalid_mode(local_operator, mode):
    op = local_operator.to_async_operator()
    with pytest.raises(ValueError, match="file mode"):
        await op.open("data", mode)


CONFLICTING_OPEN_OPTIONS = [
    ("ab", {"append": False}, "append=False"),
    ("ab", {"if_not_exists": True}, "if_not_exists=True"),
    ("xb", {"if_not_exists": False}, "if_not_exists=False"),
    ("xb", {"append": True}, "append=True"),
]


@pytest.mark.parametrize(("mode", "kwargs", "match"), CONFLICTING_OPEN_OPTIONS)
def test_sync_open_conflicting_options(local_operator, mode, kwargs, match):
    with pytest.raises(ValueError, match=match):
        local_operator.open("data", mode, **kwargs)


@pytest.mark.asyncio
@pytest.mark.parametrize(("mode", "kwargs", "match"), CONFLICTING_OPEN_OPTIONS)
async def test_async_open_conflicting_options(local_operator, mode, kwargs, match):
    op = local_operator.to_async_operator()
    with pytest.raises(ValueError, match=match):
        await op.open("data", mode, **kwargs)


NONE_WRITE_OPTIONS = {
    "append": None,
    "chunk": None,
    "concurrent": None,
    "cache_control": None,
    "content_type": None,
    "content_disposition": None,
    "content_encoding": None,
    "content_language": None,
    "if_match": None,
    "if_none_match": None,
    "if_not_exists": None,
    "user_metadata": None,
    "expires": None,
    "checksum": None,
    "offset": None,
    "limit": None,
    "if_version_match": None,
    "if_version_not_match": None,
    "content_length_hint": None,
}

NONE_READ_OPTIONS = {
    "version": None,
    "concurrent": None,
    "chunk": None,
    "offset": None,
    "prefetch": None,
    "size": None,
    "limit": None,
    "if_match": None,
    "if_none_match": None,
    "if_version_match": None,
    "if_version_not_match": None,
    "if_modified_since": None,
    "if_unmodified_since": None,
    "content_length_hint": None,
    "if_not_changed": None,
    "append": None,
    "checksum": None,
    "content_type": None,
    "cache_control": None,
    "content_disposition": None,
    "content_language": None,
    "expires": None,
}


@pytest.mark.parametrize(
    ("mode", "option", "value"),
    [
        ("rb", "if_modified_since", datetime(2025, 1, 1, tzinfo=UTC)),
        ("rb", "if_unmodified_since", datetime(2025, 1, 1, tzinfo=UTC)),
        ("wb", "if_match", "etag"),
        ("wb", "if_none_match", "etag"),
    ],
)
def test_open_forwards_conditions(local_operator, mode, option, value):
    operation = "read" if mode == "rb" else "write"
    op = local_operator.layer(
        opendal.layers.CapabilityOverrideLayer(f"{operation}_with_{option}=false")
    )
    op.write("data", b"before")
    with pytest.raises(Unsupported, match=option):
        op.open("data", mode, **{option: value})
    assert op.read("data") == b"before"


def test_sync_open_none_options(local_operator):
    op = local_operator
    with op.open("data", "wb", **NONE_WRITE_OPTIONS) as file:
        assert file.write(b"hello") == 5
    with op.open("data", "rb", **NONE_READ_OPTIONS) as file:
        assert file.read() == b"hello"
    with pytest.raises(TypeError):
        op.open("data", "rb", offset="invalid")


@pytest.mark.asyncio
async def test_async_open_none_options(local_operator):
    op = local_operator.to_async_operator()
    async with await op.open("data", "wb", **NONE_WRITE_OPTIONS) as file:
        assert await file.write(b"hello") == 5
    async with await op.open("data", "rb", **NONE_READ_OPTIONS) as file:
        assert await file.read() == b"hello"
    with pytest.raises(TypeError):
        await op.open("data", "rb", offset="invalid")


INVALID_OPEN_KWARGS = [
    ("rb", {"abort_on_error": True}, "abort_on_error"),
    ("rb", {"if_matches": "etag"}, "if_matches"),
    ("rb", {"if_matches": None}, "if_matches"),
    ("wb", {"if_not_exist": True}, "if_not_exist"),
    ("rb", {"append": True}, "append"),
    ("rb", {"checksum": "crc32c"}, "checksum"),
    ("rb", {"if_not_exists": True}, "if_not_exists"),
    ("rb", {"content_encoding": "gzip"}, "content_encoding"),
    ("rb", {"content_language": "fr"}, "content_language"),
    ("rb", {"expires": timedelta(seconds=1)}, "expires"),
    ("rb", {"user_metadata": {"a": "b"}}, "user_metadata"),
    ("rb", {"content_type": "text/plain"}, "content_type"),
    ("rb", {"cache_control": "no-cache"}, "cache_control"),
    ("rb", {"content_disposition": "inline"}, "content_disposition"),
    ("rb", {"limit": 1}, "limit"),
    ("wb", {"limit": 1}, "limit"),
    ("wb", {"content_length_hint": 1}, "content_length_hint"),
    ("wb", {"offset": 0}, "offset"),
    ("wb", {"size": 10}, "size"),
    ("wb", {"prefetch": 1}, "prefetch"),
    ("wb", {"version": "v1"}, "version"),
    ("ab", {"offset": 0}, "offset"),
    ("xb", {"size": 1}, "size"),
]


@pytest.mark.parametrize(("mode", "kwargs", "key"), INVALID_OPEN_KWARGS)
def test_sync_open_rejects_unknown_and_cross_mode_kwargs(
    local_operator, mode, kwargs, key
):
    local_operator.write("data", b"original")
    with pytest.raises(TypeError, match=key):
        local_operator.open("data", mode, **kwargs)
    assert local_operator.read("data") == b"original"


@pytest.mark.asyncio
@pytest.mark.parametrize(("mode", "kwargs", "key"), INVALID_OPEN_KWARGS)
async def test_async_open_rejects_unknown_and_cross_mode_kwargs(
    local_operator, mode, kwargs, key
):
    op = local_operator.to_async_operator()
    await op.write("data", b"original")
    with pytest.raises(TypeError, match=key):
        await op.open("data", mode, **kwargs)
    assert await op.read("data") == b"original"


def test_sync_read_accepts_response_header_overrides(local_operator):
    local_operator.write("data", b"hello")
    assert (
        local_operator.read(
            "data",
            content_type="text/plain",
            cache_control="no-cache",
            content_disposition="inline",
        )
        == b"hello"
    )


@pytest.mark.asyncio
async def test_async_read_accepts_response_header_overrides(local_operator):
    op = local_operator.to_async_operator()
    await op.write("data", b"hello")
    assert (
        await op.read(
            "data",
            content_type="text/plain",
            cache_control="no-cache",
            content_disposition="inline",
        )
        == b"hello"
    )
