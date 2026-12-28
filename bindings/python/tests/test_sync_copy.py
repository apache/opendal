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

from opendal.exceptions import (
    ConditionNotMatch,
    ConfigInvalid,
    IsADirectory,
    IsSameFile,
    NotFound,
    Unsupported,
)

COPY_CONDITIONS = (
    "if_match",
    "if_none_match",
    "if_version_match",
    "if_version_not_match",
)
COPY_METADATA = {
    "content_type": "text/csv",
    "content_language": "fr-CA",
    "content_disposition": "attachment",
    "content_encoding": "identity",
    "cache_control": "no-store",
    "user_metadata": {"origin": "copy"},
}


def has_identity(meta):
    return meta.version is not None or (
        meta.etag is not None and not meta.etag.startswith('W/"')
    )


@pytest.mark.need_capability("read", "write", "copy")
def test_sync_copy(service_name, operator, async_operator):
    source_path = f"random_file_{str(uuid4())}"
    content = os.urandom(1024)
    operator.write(source_path, content)
    target_path = f"random_file_{str(uuid4())}"
    operator.copy(source_path, target_path)
    read_content = operator.read(target_path)
    assert read_content is not None
    assert read_content == content
    operator.delete(source_path)
    operator.delete(target_path)


@pytest.mark.need_capability("read", "write", "copy")
def test_sync_copy_non_exist(service_name, operator, async_operator):
    source_path = f"random_file_{str(uuid4())}"
    target_path = f"random_file_{str(uuid4())}"
    with pytest.raises(NotFound):
        operator.copy(source_path, target_path)


@pytest.mark.need_capability("read", "write", "copy", "create_dir")
def test_sync_copy_source_directory(service_name, operator, async_operator):
    source_path = f"random_file_{str(uuid4())}/"
    operator.create_dir(source_path)
    target_path = f"random_file_{str(uuid4())}"
    with pytest.raises(IsADirectory):
        operator.copy(source_path, target_path)


@pytest.mark.need_capability("read", "write", "copy", "create_dir")
def test_sync_copy_target_directory(service_name, operator, async_operator):
    source_path = f"random_file_{str(uuid4())}"
    content = os.urandom(1024)
    operator.write(source_path, content)
    target_path = f"random_file_{str(uuid4())}/"
    operator.create_dir(target_path)
    with pytest.raises(IsADirectory):
        operator.copy(source_path, target_path)
    operator.delete(source_path)
    operator.delete(target_path)


@pytest.mark.need_capability("read", "write", "copy")
def test_sync_copy_self(service_name, operator, async_operator):
    source_path = f"random_file_{str(uuid4())}"
    content = os.urandom(1024)
    operator.write(source_path, content)
    with pytest.raises(IsSameFile):
        operator.copy(source_path, source_path)
    operator.delete(source_path)


@pytest.mark.need_capability("read", "write", "copy")
def test_sync_copy_nested(service_name, operator, async_operator):
    source_path = f"random_file_{str(uuid4())}"
    target_path = f"random_file_{str(uuid4())}/{str(uuid4())}/{str(uuid4())}"
    content = os.urandom(1024)
    operator.write(source_path, content)
    operator.copy(source_path, target_path)
    target_content = operator.read(target_path)
    assert target_content is not None
    assert target_content == content
    operator.delete(source_path)
    operator.delete(target_path)


@pytest.mark.need_capability("read", "write", "copy")
def test_sync_copy_overwrite(service_name, operator, async_operator):
    source_path = f"random_file_{str(uuid4())}"
    target_path = f"random_file_{str(uuid4())}"
    source_content = os.urandom(1024)
    target_content = os.urandom(1024)
    assert source_content != target_content
    operator.write(source_path, source_content)
    operator.write(target_path, target_content)
    operator.copy(source_path, target_path)
    target_content = operator.read(target_path)
    assert target_content is not None
    assert target_content == source_content
    operator.delete(source_path)
    operator.delete(target_path)


@pytest.mark.need_capability("read", "write", "delete")
def test_sync_copy_if_not_exists_unsupported(service_name, operator):
    if service_name not in {"memory", "fs"}:
        pytest.skip("test requires memory or fs")
    if operator.capability().copy_with_if_not_exists:
        pytest.skip("service supports conditional copy")

    source_path = f"random_file_{uuid4()}"
    target_path = f"random_file_{uuid4()}"
    source_content = b"source contents"
    target_content = b"target contents"
    operator.write(source_path, source_content)
    operator.write(target_path, target_content)
    try:
        with pytest.raises(Unsupported, match="if_not_exists"):
            operator.copy(source_path, target_path, if_not_exists=True)
        assert operator.read(source_path) == source_content
        assert operator.read(target_path) == target_content
    finally:
        operator.delete(source_path)
        operator.delete(target_path)


@pytest.mark.need_capability("read", "write", "stat", "delete", "copy")
def test_sync_copy_with_conditions(operator):
    source, target = f"random_file_{uuid4()}", f"random_file_{uuid4()}"
    operator.write(source, b"source")
    operator.write(target, b"target")
    try:
        cap = operator.capability()
        for name in COPY_CONDITIONS:
            if not getattr(cap, f"copy_with_{name}"):
                with pytest.raises(Unsupported, match=name):
                    operator.copy(source, target, **{name: "1"})
        meta = operator.stat(target)
        if cap.copy_with_if_none_match and meta.etag is not None:
            with pytest.raises(ConditionNotMatch):
                operator.copy(source, target, if_none_match=meta.etag)
        if cap.copy_with_if_version_match and meta.version is not None:
            with pytest.raises(ConditionNotMatch):
                operator.copy(source, target, if_version_match=f"{meta.version}0")
        if cap.copy_with_if_version_not_match and meta.version is not None:
            with pytest.raises(ConditionNotMatch):
                operator.copy(source, target, if_version_not_match=meta.version)
        if cap.copy_with_if_match and meta.etag is not None:
            with pytest.raises(ConditionNotMatch):
                operator.copy(source, target, if_match='"stale"')
            assert operator.read(target) == b"target"
            operator.copy(source, target, if_match=meta.etag)
            assert operator.read(target) == b"source"
        else:
            assert operator.read(target) == b"target"
    finally:
        operator.delete(source)
        operator.delete(target)


@pytest.mark.need_capability("read", "write", "stat", "delete", "copy")
def test_sync_copy_if_not_changed(operator):
    source, target = f"random_file_{uuid4()}", f"random_file_{uuid4()}"
    operator.write(source, b"source")
    operator.write(target, b"first")
    stale = operator.stat(target)
    operator.write(target, b"second")
    try:
        cap = operator.capability()
        if not has_identity(stale):
            with pytest.raises(ConfigInvalid):
                operator.copy(source, target, if_not_changed=stale)
        elif not (cap.copy_with_if_match or cap.copy_with_if_version_match):
            with pytest.raises(Unsupported):
                operator.copy(source, target, if_not_changed=stale)
        else:
            with pytest.raises(ConditionNotMatch):
                operator.copy(source, target, if_not_changed=stale)
            assert operator.read(target) == b"second"
            operator.copy(source, target, if_not_changed=operator.stat(target))
            assert operator.read(target) == b"source"
    finally:
        operator.delete(source)
        operator.delete(target)


@pytest.mark.need_capability("read", "write", "stat", "delete", "copy")
def test_sync_copy_with_metadata(operator):
    source, target = f"random_file_{uuid4()}", f"random_file_{uuid4()}"
    operator.write(source, b"a,b")
    try:
        cap = operator.capability()
        for name, value in COPY_METADATA.items():
            with pytest.raises(ConfigInvalid, match="replace_metadata"):
                operator.copy(source, source, **{name: value})

        if not cap.copy_with_replace_metadata:
            with pytest.raises(Unsupported, match="replace_metadata"):
                operator.copy(source, source, replace_metadata=True)
            return

        presentation = {
            key: value for key, value in COPY_METADATA.items() if key != "user_metadata"
        }
        if cap.copy_with_user_metadata:
            operator.copy(source, target, replace_metadata=True, **COPY_METADATA)
        else:
            with pytest.raises(Unsupported, match="user_metadata"):
                operator.copy(source, target, replace_metadata=True, user_metadata={})
            operator.copy(source, target, replace_metadata=True, **presentation)

        meta = operator.stat(target)
        if cap.copy_with_user_metadata:
            assert meta.user_metadata == COPY_METADATA["user_metadata"]
        assert operator.read(target) == b"a,b"

        operator.copy(target, target, replace_metadata=True)
        cleared = operator.stat(target)
        assert not cleared.user_metadata
        for key, expected in presentation.items():
            assert getattr(meta, key) in (None, expected, getattr(cleared, key))
        assert operator.read(target) == b"a,b"
    finally:
        operator.delete(source)
        operator.delete(target)


@pytest.mark.need_capability("read", "write", "stat", "delete", "copy")
def test_sync_copy_source_version(operator):
    source, target = f"random_file_{uuid4()}", f"random_file_{uuid4()}"
    operator.write(source, b"first")
    first = operator.stat(source).version
    operator.write(source, b"second")
    try:
        if not operator.capability().copy_with_source_version:
            with pytest.raises(Unsupported, match="source_version"):
                operator.copy(source, target, source_version="1")
        elif first is not None:
            operator.copy(source, target, source_version=first)
            assert operator.read(target) == b"first"
    finally:
        operator.delete(source)
        operator.delete(target)
