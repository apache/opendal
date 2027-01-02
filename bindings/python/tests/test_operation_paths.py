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
import subprocess
import sys
from pathlib import Path

import pytest

import opendal


@pytest.mark.parametrize("operator_type", [opendal.Operator, opendal.AsyncOperator])
@pytest.mark.asyncio
async def test_invalid_paths_fail_before_dispatch(operator_type, tmp_path):
    op = operator_type("fs", root=tmp_path)
    existing = tmp_path / "report-\ufffd"
    existing.write_bytes(b"original")
    for path in ("report-\udcfe", Path("report-\udcff")):
        with pytest.raises(UnicodeEncodeError):
            op.write(path, b"overwrite")
        with pytest.raises(UnicodeEncodeError):
            op.copy(path, "copy")
        with pytest.raises(UnicodeEncodeError):
            op.rename(existing.name, path)
        with pytest.raises(UnicodeEncodeError):
            op.delete_many([existing.name, (path, {})])
        with pytest.raises(UnicodeEncodeError):
            op.compose([{"path": path}], "target")
        with pytest.raises(UnicodeEncodeError):
            op.compose([path], "target")
    assert list(tmp_path.iterdir()) == [existing]
    assert existing.read_bytes() == b"original"


@pytest.mark.skipif(sys.platform != "linux", reason="Use the Linux C locale for ASCII")
def test_unicode_paths_with_ascii_filesystem_encoding(tmp_path):
    subprocess.run(
        [sys.executable, __file__, str(tmp_path)],
        env={
            **os.environ,
            "LC_ALL": "C",
            "PYTHONUTF8": "0",
            "PYTHONCOERCECLOCALE": "0",
        },
        check=True,
        timeout=15,
    )


if __name__ == "__main__":
    assert sys.getfilesystemencoding() == "ascii"
    name = "résumé-雪-\ufffd"
    for operator in (
        opendal.Operator("memory"),
        opendal.Operator("fs", root=sys.argv[1]),
    ):
        operator.write(Path(name), b"data")
        assert operator.read(name) == b"data"
        paths = [entry.path for entry in operator.list("") if entry.metadata.is_file]
        assert paths == [name]
        assert operator.read(paths[0]) == b"data"
