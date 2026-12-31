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

import tempfile
import textwrap
import unittest
from pathlib import Path

from plan import plan


def write_manifest(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(textwrap.dedent(content).strip() + "\n", encoding="utf-8")


class ReleaseRustPlanTest(unittest.TestCase):
    def test_fixture_plan_orders_path_dependencies(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)

            write_manifest(
                root / "rust" / "core" / "Cargo.toml",
                """
                [package]
                name = "opendal-core"
                version = "0.1.0"
                """,
            )
            write_manifest(
                root / "rust" / "layers" / "retry" / "Cargo.toml",
                """
                [package]
                name = "opendal-layer-retry"
                version = "0.1.0"

                [dependencies]
                opendal-core = { path = "../../core", version = "0.1.0" }
                """,
            )
            write_manifest(
                root / "rust" / "services" / "fs" / "Cargo.toml",
                """
                [package]
                name = "opendal-service-fs"
                version = "0.1.0"

                [dependencies]
                opendal-core = { path = "../../core", version = "0.1.0" }
                """,
            )
            write_manifest(
                root / "rust" / "opendal" / "Cargo.toml",
                """
                [package]
                name = "opendal"
                version = "0.1.0"

                [dependencies]
                opendal-core = { path = "../core", version = "0.1.0" }
                opendal-layer-retry = { path = "../layers/retry", version = "0.1.0" }
                opendal-blocking = { path = "../blocking", version = "0.1.0", optional = true }
                opendal-testkit = { path = "../testkit", version = "0.1.0", optional = true }

                [target.'cfg(unix)'.build-dependencies]
                opendal-service-fs = { path = "../services/fs", version = "0.1.0" }
                """,
            )
            write_manifest(
                root / "rust" / "blocking" / "Cargo.toml",
                """
                [package]
                name = "opendal-blocking"
                version = "0.1.0"

                [dependencies]
                opendal-core = { path = "../core", version = "0.1.0" }
                """,
            )
            write_manifest(
                root / "rust" / "testkit" / "Cargo.toml",
                """
                [package]
                name = "opendal-testkit"
                version = "0.1.0"

                [dependencies]
                opendal-core = { path = "../core", version = "0.1.0" }
                """,
            )
            write_manifest(
                root / "rust" / "services" / "private" / "Cargo.toml",
                """
                [package]
                name = "opendal-service-private"
                version = "0.1.0"
                publish = false
                """,
            )

            # A checkout may still contain an old integration directory.
            write_manifest(
                root / "integrations" / "leftover" / "Cargo.toml",
                """
                [package]
                name = "leftover"
                version = "0.1.0"
                """,
            )

            result = plan(root)
            self.assertEqual(
                result,
                [
                    "rust/core",
                    "rust/blocking",
                    "rust/layers/retry",
                    "rust/services/fs",
                    "rust/testkit",
                    "rust/opendal",
                ],
            )

    def test_repository_release_paths_and_dependency_order(self):
        result = plan()
        self.assertNotIn("bindings/python", result)
        self.assertNotIn("rust/examples/basic", result)

        self.assertLess(
            result.index("rust/core"), result.index("rust/executors/compio")
        )
        self.assertLess(result.index("rust/core"), result.index("rust/executors/tokio"))
        self.assertLess(
            result.index("rust/core"), result.index("rust/http-transports/cyper")
        )
        self.assertLess(
            result.index("rust/core"), result.index("rust/http-transports/reqwest")
        )
        self.assertLess(result.index("rust/executors/tokio"), result.index("rust/opendal"))
        self.assertLess(result.index("rust/http-transports/reqwest"), result.index("rust/opendal"))
        self.assertLess(result.index("rust/core"), result.index("rust/layers/cache"))
        self.assertLess(result.index("rust/layers/cache"), result.index("rust/opendal"))
        self.assertLess(result.index("rust/core"), result.index("rust/blocking"))
        self.assertLess(result.index("rust/blocking"), result.index("rust/opendal"))
        self.assertLess(result.index("rust/core"), result.index("rust/reqsign"))
        self.assertLess(result.index("rust/reqsign"), result.index("rust/services/s3"))
        self.assertLess(result.index("rust/services/s3"), result.index("rust/opendal"))
        self.assertLess(result.index("rust/testkit"), result.index("rust/opendal"))


if __name__ == "__main__":
    unittest.main()
