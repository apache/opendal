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

from uuid import uuid4

import pytest

import opendal


@pytest.mark.need_capability("read", "write", "copy", "list", "list_with_start_after")
def test_sync_list_with_start_after(service_name, operator, async_operator):
    test_dir = f"test_sync_list_dir_{uuid4()}/"
    operator.create_dir(test_dir)

    # 1. Prepare data
    files_to_create = [f"{test_dir}file_{i}" for i in range(5)]
    for f in files_to_create:
        operator.write(f, b"test_content")

    # 2. Test basic list
    entries = sorted(
        [entry.path for entry in operator.list(test_dir)]
    )  # Ensure order for comparison
    expected_files = sorted([test_dir, *files_to_create])
    assert entries == expected_files, (
        f"Basic list failed. Expected {expected_files}, got {entries}"
    )

    # 3. Test list with start_after
    start_after_file = files_to_create[2]  # e.g., test_dir/file_2
    entries_after = []
    # Note: start_after expects the *full path* relative to the operator root
    entries_after = sorted(
        [entry.path for entry in operator.list(test_dir, start_after=start_after_file)]
    )  # Ensure order

    # Expected files are those lexicographically after start_after_file
    expected_files_after = sorted([f for f in files_to_create if f > start_after_file])
    assert entries_after == expected_files_after, (
        f"Expected {expected_files_after} after {start_after_file}, got {entries_after}"
    )
    # 6. Cleanup
    operator.delete(test_dir, recursive=True)


@pytest.mark.need_capability("write", "list", "list_with_glob")
def test_sync_list_with_glob(service_name, operator, async_operator):
    test_dir = f"test_sync_list_glob_dir_{uuid4()}/"
    for path in ["a.txt", "b.log", "sub/c.txt"]:
        operator.write(f"{test_dir}{path}", b"test_content")

    entries = sorted(entry.path for entry in operator.list(test_dir, glob="**/*.txt"))
    assert entries == [f"{test_dir}a.txt", f"{test_dir}sub/c.txt"]

    with pytest.raises(opendal.exceptions.ConfigInvalid):
        operator.list(test_dir, glob="")

    operator.delete(test_dir, recursive=True)


@pytest.mark.need_capability("write", "list", "delete")
def test_sync_list_entry_attributes_and_missing_prefix(operator):
    test_dir = f"test_sync_list_entry_{uuid4()}/"
    file_path = f"{test_dir}item.txt"
    operator.write(file_path, b"payload")
    try:
        entries = {entry.path: entry for entry in operator.list(test_dir)}
        assert file_path in entries
        entry = entries[file_path]
        assert entry.name == "item.txt"
        assert entry.metadata.mode == opendal.types.EntryMode.File
        assert str(entry) == file_path
        assert file_path in repr(entry)
        assert list(operator.list(f"missing_prefix_{uuid4()}/")) == []
    finally:
        operator.delete(test_dir, recursive=True)
