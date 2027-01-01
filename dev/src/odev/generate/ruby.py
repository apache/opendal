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

from dataclasses import asdict
from pathlib import Path

from . import capability, metadata
from .metadata import MetadataKind
from .output import TYPES, Output, templates


def ruby_method_name(name: str, kind: MetadataKind) -> str:
    if name.startswith("is_") and kind in (MetadataKind.BOOL, MetadataKind.OPTION_BOOL):
        return name[3:] + "?"
    return name


def generate(out: Output):
    env = templates("ruby")
    src = Path("bindings/ruby/src")
    manifest = capability.parse_manifest(TYPES / "capability.rs")
    out.render(
        env,
        "capability_rs",
        src / "capability.rs",
        fields=[e.as_field() for e in manifest.fields],
        hints=manifest.hints,
    )
    methods = [
        dict(asdict(f), ruby_name=ruby_method_name(f.name, f.kind))
        for f in metadata.parse(TYPES / "metadata.rs")
    ]
    out.render(env, "metadata_rs", src / "metadata.rs", methods=methods)
