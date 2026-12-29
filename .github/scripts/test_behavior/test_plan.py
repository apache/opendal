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
from pathlib import Path

from plan import (
    BINDING_PR_SMOKE_SETUPS,
    CORE_PR_SMOKE_SETUPS,
    INTEGRATIONS,
    LANGUAGE_BINDING,
    _filter_binding_cases,
    plan,
    provided_cases,
    validate_nightly_plan,
)


class BehaviorTestPlan(unittest.TestCase):
    def test_empty(self):
        result = plan([])
        self.assertEqual(result["components"]["core"], False)
        self.assertEqual(result["components"]["binding_java"], False)
        self.assertEqual(len(result["core"]), 0)
        self.assertEqual(len(result["binding_java"]), 0)
        self.assertEqual(result["notes"], [])

    def test_shared_core_change_runs_local_smoke_only_without_binding_fanout(self):
        result = plan(["rust/Cargo.toml"])
        self.assertTrue(result["components"]["core"])
        ubuntu_cases = result["core"][0]["cases"]
        actual_setups = {
            (c["service"], s) for c in ubuntu_cases for s in c["setups"]
        }
        self.assertEqual(actual_setups, CORE_PR_SMOKE_SETUPS)
        # Windows fs smoke is included because fs is in the core smoke set.
        windows = next(v for v in result["core"] if v["os"] == "windows-latest")
        self.assertEqual(windows["cases"][0]["setups"], ["local_fs"])
        # Shared core changes do not fan out to all 8 bindings on PR.
        for language in LANGUAGE_BINDING:
            self.assertFalse(result["components"][f"binding_{language}"], language)
        self.assertFalse(result["components"]["integration_object_store"])

    def test_virtual_workspace_paths(self):
        self.assertEqual(plan(["rust/opendal/src/lib.rs"])["core"], plan(["rust/Cargo.toml"])["core"])
        for directory in ("rust/core/benches", "rust/opendal/benches", "rust/core/src/docs"):
            self.assertFalse(plan([f"{directory}/example.rs"])["components"]["core"])
        memory = plan(["rust/core/src/services/memory/backend.rs"])
        self.assertEqual({case["service"] for job in memory["core"] for case in job["cases"]}, {"memory"})

    def test_single_service_change_is_core_only_without_binding_fanout(self):
        result = plan(["rust/services/fs/src/lib.rs"])
        self.assertTrue(result["components"]["core"])
        cases = [v["service"] for v in result["core"][0]["cases"]]
        self.assertEqual(cases, ["fs"])
        for language in LANGUAGE_BINDING:
            self.assertFalse(result["components"][f"binding_{language}"], language)
        self.assertFalse(result["components"]["integration_object_store"])

    def test_azure_common_expands_to_dependent_services(self):
        result = plan(["rust/services/azure-common/src/lib.rs"])
        self.assertTrue(result["components"]["core"])
        core_services = {c["service"] for c in result["core"][0]["cases"]}
        # azblob has a local Azurite fixture; azdls/azfile/ghac emit explicit notes.
        self.assertEqual(core_services, {"azblob"})
        notes_text = "\n".join(result["notes"])
        self.assertIn("azdls", notes_text)
        self.assertIn("azfile", notes_text)
        self.assertIn("ghac", notes_text)

    def test_live_only_service_emits_explicit_note_without_live_fixture(self):
        result = plan(["rust/services/gcs/src/backend.rs"])
        self.assertFalse(result["components"]["core"])
        self.assertTrue(
            any("gcs" in note and "Nightly Tier B" in note for note in result["notes"])
        )

    def test_github_fixture_is_live_only_and_excluded_from_pr(self):
        result = plan([".github/services/github/read_only/action.yml"])
        self.assertFalse(result["components"]["core"])
        self.assertTrue(any("github" in note for note in result["notes"]))

    def test_core_services_hdfs_native_mapping(self):
        result = plan(["rust/services/hdfs-native/src/lib.rs"])
        self.assertTrue(result["components"]["core"])
        cases = [v["service"] for v in result["core"][0]["cases"]]
        self.assertEqual(cases, ["hdfs_native"])

    def test_s3_crate_schedules_local_presets(self):
        result = plan(["rust/services/s3/src/lib.rs"])
        core_cases = {
            (case["service"], case["feature"])
            for target in result["core"]
            for case in target["cases"]
        }
        self.assertEqual(
            core_cases,
            {("s3", "services-s3")},
        )
        setups = {setup for target in result["core"] for case in target["cases"] for setup in case["setups"]}
        self.assertTrue({"minio_s3", "minio_s3_with_anonymous", "0_silo_s3"} <= setups)
        for language in LANGUAGE_BINDING:
            self.assertFalse(result["components"][f"binding_{language}"], language)

    def test_nightly_presets_keep_binding_support(self):
        provider_cases = set()
        ruby_services = set()
        go_services = set()
        for mode in ("nightly-local", "nightly-live"):
            result = plan([], mode=mode)
            provider_cases.update(
                (case["service"], case["feature"])
                for target in result["core"]
                for case in target["cases"]
                if case["service"] in {"s3", "r2"}
            )
            for language, services in (("ruby", ruby_services), ("go", go_services)):
                services.update(
                    case["setup"] if case["service"] == "s3" else case["service"]
                    for target in result[f"binding_{language}"]
                    for case in target["cases"]
                )
        self.assertEqual(
            provider_cases,
            {
                ("s3", "services-s3"),
            },
        )
        self.assertTrue({"minio_s3", "0_silo_s3", "tos"}.issubset(go_services))
        self.assertNotIn("r2", go_services)
        self.assertIn("minio_s3", ruby_services)
        self.assertNotIn("r2", ruby_services)

    def test_hf3fs_uses_ubuntu_22(self):
        result = plan(["rust/services/hf3fs/src/lib.rs"])
        self.assertEqual(result["core"], [{
            "os": "ubuntu-22.04",
            "cases": [{
                "service": "hf3fs",
                "feature": "services-hf3fs",
                "setups": ["single_node"],
            }],
        }])
        for language in ["java", "python", "ruby", "nodejs", "go", "c", "cpp", "dotnet"]:
            self.assertEqual(result[f"binding_{language}"], [])

    def test_sftp_runs_windows_openssh_only_on_windows(self):
        result = plan(["rust/services/sftp/src/lib.rs"])
        setups_by_os = {
            target["os"]: {
                (case["service"], setup)
                for case in target["cases"]
                for setup in case["setups"]
            }
            for target in result["core"]
        }
        self.assertEqual(
            setups_by_os,
            {
                "ubuntu-latest": {
                    ("sftp", "sftp"),
                    ("sftp", "sftp_with_default_root"),
                },
                "windows-latest": {("sftp", "windows_openssh")},
            },
        )

        windows_only = [
            {"service": "sftp", "setup": "windows_openssh", "feature": "services-sftp"}
        ]
        for language in LANGUAGE_BINDING:
            with self.subTest(language=language):
                self.assertEqual(_filter_binding_cases(windows_only, language), [])

    def test_core_groups_multiple_setups(self):
        result = plan(["rust/services/webdav/src/lib.rs"])
        cases = result["core"][0]["cases"]
        webdav = next(v for v in cases if v["service"] == "webdav")
        self.assertEqual(webdav["feature"], "services-webdav")

        self.assertIn("nginx_with_empty_password", webdav["setups"])
        self.assertIn("nginx_with_password", webdav["setups"])
        self.assertIn("nginx_with_redirect", webdav["setups"])
        self.assertEqual(
            len([v for v in cases if v["service"] == "webdav"]),
            1,
        )

    def test_core_action_and_planner_changes_trigger_core_smoke(self):
        for changed in (
            ".github/actions/test_behavior_core/action.yaml",
            ".github/scripts/test_behavior/plan.py",
        ):
            with self.subTest(changed=changed):
                result = plan([changed])
                self.assertTrue(result["components"]["core"])
                actual_setups = {
                    (c["service"], s)
                    for c in result["core"][0]["cases"]
                    for s in c["setups"]
                }
                self.assertEqual(actual_setups, CORE_PR_SMOKE_SETUPS)

    def test_service_setups_do_not_checkout(self):
        service_dir = Path(__file__).parents[2] / "services"
        setup_actions = service_dir.glob("*/*/action.yml")

        for action in setup_actions:
            self.assertNotIn("actions/checkout@", action.read_text(), str(action))

    def test_binding_java_runs_local_smoke_set_only(self):
        result = plan(["bindings/java/pom.xml"])
        self.assertFalse(result["components"]["core"])
        self.assertTrue(result["components"]["binding_java"])
        actual = {
            (c["service"], c["setup"])
            for target in result["binding_java"]
            for c in target["cases"]
        }
        self.assertEqual(actual, BINDING_PR_SMOKE_SETUPS)

    def test_binding_c_change_triggers_c_and_go_smoke(self):
        result = plan(["bindings/c/src/lib.rs"])
        self.assertTrue(result["components"]["binding_c"])
        self.assertTrue(result["components"]["binding_go"])
        self.assertFalse(result["components"]["binding_java"])
        go_oses = {target["os"] for target in result["binding_go"]}
        self.assertEqual(go_oses, {"ubuntu-latest", "windows-latest", "macos-latest"})

    def test_go_behavior_action_triggers_the_local_smoke_set(self):
        result = plan([".github/actions/test_behavior_binding_go/action.yaml"])
        self.assertTrue(result["components"]["binding_go"])
        linux = next(
            target for target in result["binding_go"] if target["os"] == "ubuntu-latest"
        )
        self.assertEqual(
            {(case["service"], case["setup"]) for case in linux["cases"]},
            BINDING_PR_SMOKE_SETUPS,
        )

    def test_dependency_union_combines_core_and_service_and_binding(self):
        result = plan([
            "rust/core/src/types/operator/operator.rs",
            "rust/services/webdav/src/backend.rs",
            "bindings/python/src/lib.rs",
        ])
        core_services = {c["service"] for c in result["core"][0]["cases"]}
        self.assertTrue({"memory", "fs", "s3", "azblob", "http", "webdav"} <= core_services)
        self.assertTrue(result["components"]["binding_python"])
        self.assertFalse(result["components"]["binding_java"])

    def test_integration_object_store(self):
        result = plan(["integrations/object_store/Cargo.toml"])
        self.assertTrue(result["components"]["integration_object_store"])
        services = {
            v["service"] for v in result["integration_object_store"][0]["cases"]
        }
        self.assertEqual(services, {"fs", "s3"})

    def test_nightly_local_and_live_partition_all_setups(self):
        service_dir = Path(__file__).parents[2] / "services"
        all_setups = {
            (action.parents[1].name, action.parent.name)
            for action in service_dir.glob("*/*/action.yml")
        }
        local_setups = {
            (c["service"], c["setup"]) for c in provided_cases(mode="nightly-local")
        }
        live_setups = {
            (c["service"], c["setup"]) for c in provided_cases(mode="nightly-live")
        }

        self.assertEqual(local_setups & live_setups, set())
        self.assertEqual(local_setups | live_setups, all_setups)
        self.assertNotIn(("github", "read_only"), local_setups)
        self.assertIn(("github", "read_only"), live_setups)

    def test_nightly_local_ignores_empty_diff_and_covers_all_components(self):
        result = plan([], mode="nightly-local")
        self.assertTrue(result["components"]["core"])
        for language in LANGUAGE_BINDING:
            self.assertTrue(result["components"][f"binding_{language}"], language)
        for integration in INTEGRATIONS:
            self.assertTrue(
                result["components"][f"integration_{integration}"], integration
            )

        core_setups = {
            (case["service"], setup)
            for target in result["core"]
            for case in target["cases"]
            for setup in case["setups"]
        }
        self.assertIn(("memory", "memory"), core_setups)
        self.assertIn(("fs", "local_fs"), core_setups)
        self.assertNotIn(("github", "read_only"), core_setups)
        self.assertNotIn(("s3", "aws_s3"), core_setups)

        obj_services = {
            case["service"]
            for target in result["integration_object_store"]
            for case in target["cases"]
        }
        self.assertEqual(obj_services, {"fs", "s3"})

        go_oses = {target["os"] for target in result["binding_go"]}
        self.assertEqual(go_oses, {"ubuntu-latest", "windows-latest", "macos-latest"})

    def test_nightly_local_keeps_ftp_for_core_and_respects_native_binding_support(self):
        result = plan([], mode="nightly-local")
        core_setups = {
            (case["service"], setup)
            for target in result["core"]
            for case in target["cases"]
            for setup in case["setups"]
        }
        self.assertIn(("ftp", "vsftpd"), core_setups)

        for language in ("java", "dotnet"):
            with self.subTest(language=language):
                binding_services = {
                    case["service"]
                    for target in result[f"binding_{language}"]
                    for case in target["cases"]
                }
                self.assertNotIn("ftp", binding_services)

    def test_nightly_local_schedules_remotestorage_setup_per_binding(self):
        result = plan([], mode="nightly-local")
        core_setups = {
            setup
            for target in result["core"]
            for case in target["cases"]
            if case["service"] == "remotestorage"
            for setup in case["setups"]
        }
        self.assertEqual(core_setups, {"armadietto", "rsilo"})

        binding_setups = {
            (language, case["setup"])
            for language in LANGUAGE_BINDING
            for target in result[f"binding_{language}"]
            for case in target["cases"]
            if case["service"] == "remotestorage"
        }
        self.assertEqual(
            binding_setups,
            {
                ("c", "rsilo"),
                ("cpp", "rsilo"),
                ("dotnet", "armadietto"),
                ("go", "rsilo"),
                ("java", "rsilo"),
                ("nodejs", "armadietto"),
                ("python", "armadietto"),
            },
        )

    def test_nightly_live_ignores_empty_diff_and_excludes_local_setups(self):
        result = plan([], mode="nightly-live")
        self.assertTrue(result["components"]["core"])
        self.assertTrue(result["components"]["integration_object_store"])

        core_cases = result["core"][0]["cases"]
        # Each live setup runs as an independent core job for per-setup reporting.
        self.assertTrue(all(len(c["setups"]) == 1 for c in core_cases))
        self.assertTrue(all("label" in c for c in core_cases))
        core_setups = {
            (case["service"], setup)
            for target in result["core"]
            for case in target["cases"]
            for setup in case["setups"]
        }
        self.assertIn(("github", "read_only"), core_setups)
        self.assertIn(("s3", "aws_s3"), core_setups)
        self.assertNotIn(("fs", "local_fs"), core_setups)
        self.assertNotIn(("memory", "memory"), core_setups)

        go_oses = {target["os"] for target in result["binding_go"]}
        self.assertEqual(go_oses, {"ubuntu-latest"})

    def test_validate_nightly_plan_rejects_empty_components(self):
        empty = {"components": {"core": False}, "core": []}
        with self.assertRaises(RuntimeError):
            validate_nightly_plan(empty, "nightly-local")
        with self.assertRaises(RuntimeError):
            validate_nightly_plan(empty, "nightly-live")


if __name__ == "__main__":
    unittest.main()
