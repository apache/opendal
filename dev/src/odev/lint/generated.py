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

from itertools import zip_longest

from .. import generate
from . import Lint, Violation

BINDINGS = Lint(
    "generated_bindings_up_to_date",
    "Check generated bindings and website data against current inputs.",
    "Stale generated files expose inconsistent APIs and documentation.",
    "Run the indicated just generate command for each affected target and commit the results.",
)

LINTS = [BINDINGS]


def check(rules):
    for language in generate.TARGETS:
        out = generate.Output.check()
        generate.run(language, out)
        for path, expected in sorted(out.files.items()):
            try:
                actual = path.read_bytes().decode()
            except FileNotFoundError:
                first = next(iter(expected.splitlines()), "<end of file>")
                yield BINDINGS, violation(language, path.as_posix(), "missing", 1, first)
                continue
            if actual == expected:
                continue
            lines = zip_longest(actual.splitlines(keepends=True), expected.splitlines(keepends=True))
            for line, (old, new) in enumerate(lines, 1):
                if old != new:
                    snippet = new.rstrip("\r\n") if new is not None else "<end of file>"
                    yield BINDINGS, violation(language, path.as_posix(), "out of date", line, snippet)
                    break


def violation(language, path, reason, line, expected):
    return Violation(
        f"generated file is {reason}. Run `just generate {language}`",
        f"{path}:{line}",
        f"{line:>4} | {expected}",
    )
