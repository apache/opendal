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

import unittest

import plan


class ExtractPrPathsTests(unittest.TestCase):
    def test_extracts_all_managed_workflows(self):
        loaded = plan.load_workflow_paths()
        self.assertEqual(set(loaded.keys()), set(plan.PATH_FILTERED_WORKFLOWS.keys()))
        for key, patterns in loaded.items():
            self.assertTrue(patterns, f"expected non-empty paths for {key}")

    def test_extracts_block_and_inline_lists(self):
        block = """
name: Demo
on:
  push:
    tags:
      - '*'
  pull_request:
    branches:
      - main
    paths:
      # comment
      - "rust/**"
      - '!rust/core/src/docs/**'
      - bindings/c/** # inline comment
  workflow_call:
"""
        self.assertEqual(
            plan.extract_pr_paths(block),
            ["rust/**", "!rust/core/src/docs/**", "bindings/c/**"],
        )

        inline = """
on:
  pull_request:
    branches: [main]
    paths: ['website/**', ".asf.yaml"]
"""
        self.assertEqual(plan.extract_pr_paths(inline), ["website/**", ".asf.yaml"])


class PathMatchingTests(unittest.TestCase):
    def test_glob_and_negation_order(self):
        patterns = ["rust/core/src/**", "!rust/core/src/docs/**"]
        self.assertFalse(
            plan.matches_paths(["rust/core/src/docs/specs/op.md"], patterns)
        )
        self.assertTrue(plan.matches_paths(["rust/core/src/lib.rs"], patterns))
        self.assertTrue(
            plan.matches_paths(
                ["rust/core/src/docs/specs/op.md", "rust/core/src/lib.rs"], patterns
            )
        )

    def test_double_star_matches_zero_and_multiple_directories(self):
        self.assertTrue(plan.matches_paths(["lib.rs"], ["**/*.rs"]))
        self.assertTrue(plan.matches_paths(["rust/core/src/lib.rs"], ["**/*.rs"]))
        self.assertTrue(plan.matches_paths(["rust/Cargo.toml"], ["rust/**/Cargo.toml"]))
        self.assertTrue(
            plan.matches_paths(["rust/services/s3/Cargo.toml"], ["rust/**/Cargo.toml"])
        )
        self.assertFalse(plan.matches_paths(["bindings/c/Cargo.toml"], ["rust/**"]))


class PlanForkCiTests(unittest.TestCase):
    def test_empty_changes_skip_everything_by_default(self):
        result = plan.plan_fork_ci([])
        self.assertFalse(result["check"])
        self.assertFalse(result["core"])
        self.assertFalse(result["behavior"])
        self.assertEqual(result["selected"], [])

    def test_always_check_enables_check_only(self):
        result = plan.plan_fork_ci([], always_check=True)
        self.assertTrue(result["check"])
        self.assertFalse(result["core"])
        self.assertEqual(result["selected"], ["check"])

    def test_python_only_change_is_scoped(self):
        result = plan.plan_fork_ci(["bindings/python/src/lib.rs"])
        self.assertTrue(result["check"])
        self.assertTrue(result["binding_python"])
        self.assertTrue(result["behavior"])
        self.assertFalse(result["core"])
        self.assertFalse(result["binding_java"])
        self.assertFalse(result["java_full"])

    def test_web_source_and_workflow_select_only_web_and_check(self):
        for path in (
            "bindings/web/opendal/src/operator.ts",
            ".github/workflows/ci_bindings_web.yml",
        ):
            with self.subTest(path=path):
                result = plan.plan_fork_ci([path])
                self.assertCountEqual(result["selected"], ["check", "binding_web"])

    def test_core_docs_change_does_not_fan_out_to_bindings(self):
        result = plan.plan_fork_ci(["rust/core/src/docs/upgrade.md"])
        self.assertTrue(result["check"])
        self.assertTrue(result["core"])
        self.assertFalse(result["binding_c"])
        self.assertFalse(result["binding_java"])
        self.assertFalse(result["binding_python"])
        self.assertFalse(result["behavior"])

    def test_s3_service_change_runs_core_behavior_and_skips_reproduce(self):
        result = plan.plan_fork_ci(["rust/services/s3/src/backend.rs"])
        self.assertTrue(result["check"])
        self.assertTrue(result["core"])
        self.assertTrue(result["behavior"])
        self.assertTrue(result["edge"])
        self.assertNotIn("generated", result)
        self.assertTrue(result["odev"])
        self.assertFalse(result["odev_reproduce"])
        self.assertFalse(result["binding_java"])
        self.assertFalse(result["binding_python"])

    def test_core_internal_change_does_not_fan_out_to_bindings_or_odev(self):
        result = plan.plan_fork_ci(["rust/core/src/types/operator/operator.rs"])
        self.assertTrue(result["check"])
        self.assertTrue(result["core"])
        self.assertFalse(result["odev"])
        for key in plan.PATH_FILTERED_WORKFLOWS:
            if key.startswith("binding_"):
                self.assertFalse(result[key], f"unexpected binding trigger: {key}")

    def test_label_change_keeps_odev_checks_without_rebuilding_archives(self):
        result = plan.plan_fork_ci(["dev/scripts/label.py"])
        self.assertTrue(result["odev"])
        self.assertFalse(result["odev_reproduce"])

    def test_generator_and_lint_inputs_do_not_rebuild_archives(self):
        for path in ("dev/src/odev/generate/java.py", "dev/src/odev/lint/service.py"):
            with self.subTest(path=path):
                self.assertFalse(plan.needs_reproduction([path]))

    def test_source_release_inputs_run_odev_and_reproduction(self):
        for path in (
            "dev/release.toml",
            "dev/pyproject.toml",
            "dev/uv.lock",
            "dev/src/odev/cli.py",
            "dev/src/odev/release/archive.py",
            "dev/scripts/verify_source_reproducibility.py",
            "dev/scripts/sign_source_release.py",
            "dev/scripts/release_inventory.py",
            "LICENSE",
            "NOTICE",
            "CHANGELOG.md",
            "justfile",
            ".github/workflows/ci_odev.yml",
            ".github/workflows/release-compose.yml",
            ".github/workflows/weekly_release.yml",
        ):
            with self.subTest(path=path):
                result = plan.plan_fork_ci([path])
                self.assertTrue(result["odev"])
                self.assertTrue(result["odev_reproduce"])

    def test_generator_change_uses_narrow_java_matrix_while_java_change_uses_full(self):
        gen_change = plan.plan_fork_ci(["dev/src/odev/generate/java.py"])
        self.assertTrue(gen_change["binding_java"])
        self.assertFalse(gen_change["binding_web"])
        self.assertFalse(gen_change["java_full"])
        self.assertTrue(gen_change["odev"])
        self.assertFalse(gen_change["odev_reproduce"])

        java_change = plan.plan_fork_ci(["bindings/java/src/lib.rs"])
        self.assertTrue(java_change["binding_java"])
        self.assertTrue(java_change["java_full"])


if __name__ == "__main__":
    unittest.main()
