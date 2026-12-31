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

"""Repository lint diagnostics shared by the rule modules."""

import subprocess
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Lint:
    name: str
    summary: str
    why: str
    how_to_fix: str


@dataclass
class Violation:
    headline: str
    location: str
    snippet: str

    @classmethod
    def source(cls, path: Path, line: int, headline: str):
        source = path.read_text(encoding="utf-8").splitlines()[line - 1]
        return cls(headline, f"{path.as_posix()}:{line}", f"{line:>4} | {source.strip()}")


def cargo(*args: str) -> str:
    try:
        result = subprocess.run(["cargo", *args], capture_output=True, text=True, check=True)
    except FileNotFoundError as error:
        raise ValueError("install cargo and make it available on PATH") from error
    except subprocess.CalledProcessError as error:
        raise ValueError(f"cargo {' '.join(args)} failed: {error.stderr.strip()}") from error
    return result.stdout
