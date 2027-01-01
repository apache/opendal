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

"""Generate bindings and website data from the repository root."""

from pathlib import Path

from . import (
    c,
    capabilities_docs,
    cpp,
    docs,
    dotnet,
    java,
    layer_parser,
    layers_docs,
    nodejs,
    ocaml,
    parser,
    python,
    ruby,
)
from .output import Output

TARGETS = ("python", "java", "dotnet", "ruby", "c", "nodejs", "ocaml", "cpp", "docs")
ALIASES = {"py": "python", "cs": "dotnet", "rb": "ruby", "go": "c", "node": "nodejs"}


def run(language: str, out: Output):
    language = ALIASES.get(language, language)
    if language == "ruby":
        ruby.generate(out)
    elif language == "c":
        c.generate(out)
    elif language == "ocaml":
        ocaml.generate(out)
    elif language == "cpp":
        cpp.generate(out)
    elif language in ("java", "nodejs", "python", "dotnet", "docs"):
        services = parser.parse(Path("rust/core/src/services")) | parser.parse(Path("rust/services"))
        if language == "java":
            java.generate(out, services)
        elif language == "nodejs":
            nodejs.generate(out, services)
        elif language == "python":
            python.generate(out, services)
        elif language == "dotnet":
            dotnet.generate(out, services)
        else:
            layers = layer_parser.parse()
            capabilities_docs.generate(out, services)
            layers_docs.generate(out, layers)
            docs.generate(out, services)
    else:
        raise ValueError(f"unsupported language: {language}")
