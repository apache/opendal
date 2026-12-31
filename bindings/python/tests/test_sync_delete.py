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
from pathlib import Path
from uuid import uuid4

import pytest

import opendal
from opendal.exceptions import NotFound


def test_pathlib_directory_and_recursive_delete():
    op = opendal.Operator("memory")
    op.create_dir(Path("a/b"))
    assert op.stat("a/b/").mode.is_dir()
    op.write("batch/42/data", b"remove")
    op.write("batch/420/data", b"keep")
    op.delete(Path("batch/42"), recursive=True)
    with pytest.raises(NotFound):
        op.read("batch/42/data")
    assert op.read("batch/420/data") == b"keep"


@pytest.mark.need_capability("read", "write", "delete", "list", "create_dir")
def test_sync_recursive_delete(service_name, operator, async_operator):
    parent = f"random_dir_{str(uuid4())}"
    excepted = [
        "x/",
        "x/y",
        "x/x/",
        "x/x/y",
        "x/x/x/",
        "x/x/x/y",
        "x/x/x/x/",
    ]
    operator.write(f"{parent}/xy", b"keep")
    for path in excepted:
        if path.endswith("/"):
            operator.create_dir(f"{parent}/{path}")
        else:
            operator.write(f"{parent}/{path}", os.urandom(1024))
    operator.delete(f"{parent}/x/", recursive=True)
    for path in excepted:
        if not path.endswith("/"):
            with pytest.raises(NotFound):
                operator.read(f"{parent}/{path}")
    assert operator.read(f"{parent}/xy") == b"keep"
    operator.delete(f"{parent}/", recursive=True)


@pytest.mark.need_capability("delete")
def test_sync_delete_nonexistent_is_idempotent(operator):
    missing = f"missing_{uuid4()}"
    assert operator.delete(missing) is None
    assert operator.delete(f"{missing}/", recursive=True) is None
