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

import json
import shutil
import subprocess
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory

import tomlkit
from jinja2 import Environment, PackageLoader, StrictUndefined, TemplateError

from ..lint import cargo

TYPES = Path("rust/core/src/types")


def templates(target: str, **filters) -> Environment:
    env = Environment(loader=PackageLoader(__package__, f"templates/{target}"), undefined=StrictUndefined)
    env.filters.update(filters)
    return env


@dataclass
class Output:
    files: dict[Path, str] | None = None

    @classmethod
    def check(cls):
        return cls({})

    def render(self, env: Environment, template: str, path: Path, **context):
        try:
            content = env.get_template(template + ".j2").render(context)
        except TemplateError as error:
            raise ValueError(f"failed to render {template} for {path}: {error}") from error
        self.write(path, content + "\n")

    def write(self, path: Path, content: str):
        relative = (
            path.relative_to(Path.cwd()) if path.is_absolute() and path.is_relative_to(Path.cwd()) else path
        )
        if path.suffix == ".rs" and not relative.is_relative_to("bindings/java"):
            style = "2021" if relative.is_relative_to("bindings/c") else "2024"
            try:
                result = subprocess.run(
                    [
                        "rustfmt",
                        "--edition",
                        "2024",
                        "--style-edition",
                        style,
                        "--emit",
                        "stdout",
                        "--config-path",
                        "rustfmt.toml",
                    ],
                    check=False,
                    input=content,
                    capture_output=True,
                    encoding="utf-8",
                )
            except FileNotFoundError as error:
                raise ValueError("install rustfmt with rustup component add rustfmt") from error
            if result.returncode:
                raise ValueError(f"rustfmt failed for {path}: {result.stderr}")
            content = result.stdout
        if self.files is None:
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(content.encode())
        else:
            self.files[path] = content

    def facade_features(self, binding: Path, features: str) -> list[str]:
        def resolve(directory):
            return json.loads(
                cargo(
                    "metadata",
                    "--format-version",
                    "1",
                    "--manifest-path",
                    str(directory / "Cargo.toml"),
                    "--features",
                    features,
                )
            )

        if self.files is None:
            metadata = resolve(binding)
        else:
            # Cargo may refresh a stale lock even for metadata queries.
            with TemporaryDirectory() as tmp:
                copy_manifest(binding.resolve(), Path(tmp))
                metadata = resolve(Path(tmp))
        package = next((p for p in metadata["packages"] if p["name"] == "opendal"), None)
        if not package:
            raise ValueError("package 'opendal' not found in cargo metadata")
        for node in metadata["resolve"]["nodes"]:
            if node["id"] == package["id"]:
                return node["features"]
        raise ValueError("resolve node for 'opendal' not found in cargo metadata")


def copy_manifest(binding: Path, dest: Path):
    def rebase(table):
        for key, value in table.items():
            if isinstance(value, dict):
                rebase(value)
            elif key == "path" and isinstance(value, str):
                table[key] = str(binding / value)

    manifest = tomlkit.parse((binding / "Cargo.toml").read_text(encoding="utf-8"))
    manifest.setdefault("lib", {}).setdefault("path", "src/lib.rs")
    rebase(manifest)
    (dest / "Cargo.toml").write_text(tomlkit.dumps(manifest), encoding="utf-8")
    if (binding / "Cargo.lock").exists():
        shutil.copyfile(binding / "Cargo.lock", dest / "Cargo.lock")
