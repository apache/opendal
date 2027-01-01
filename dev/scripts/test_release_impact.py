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

"""Breaking declarations, release ranges and frozen candidate inputs."""

import base64
import io
import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import release_impact as impact
import release_lifecycle as release


class ImpactTests(unittest.TestCase):
    def pull(self, body="", labeled=False):
        return {
            "body": body,
            "labels": [{"name": "breaking-changes"}] if labeled else [],
        }

    def test_compatible_pr_needs_no_declaration(self):
        for body in (
            None,
            "",
            "Fix a typo",
            "# Breaking changes\nNone",
            "# Breaking changes\nNone.\n\n# AI Usage Statement\nNone",
            "# Breaking changes\nN/A.",
            Path(".github/pull_request_template.md").read_text(encoding="utf-8"),
        ):
            self.assertIsNone(
                impact.breaking_declaration(self.pull(body), impact.package_versions().keys())
            )

    def test_scoped_breaking_declaration_preserves_migration(self):
        body = "# Breaking changes\nAffected packages: core, bindings/java\n\nMigration:\n- Replace `old()` with `new()`.\n\n# AI Usage Statement\nNone"
        body = body.replace("\n", "\r\n")
        declaration = impact.breaking_declaration(
            self.pull(body, True), impact.package_versions().keys()
        )
        self.assertEqual(
            declaration,
            {
                "packages": ["bindings/java", "rust"],
                "migration": "- Replace `old()` with `new()`.",
            },
        )

    def test_migration_can_contain_fenced_headings(self):
        migration = "```bash\n# Update callers\nuse_new_api\n```"
        body = f"# Breaking changes\nAffected packages: core\nMigration:\n{migration}\n# AI Usage Statement\nNone"
        self.assertEqual(
            impact.breaking_declaration(self.pull(body, True), impact.package_versions().keys())[
                "migration"
            ],
            migration,
        )

    def test_inconsistent_or_incomplete_declarations_fail(self):
        valid = (
            "# Breaking changes\nAffected packages: core\nMigration:\nUse the new API."
        )
        for body, labeled in (
            ("", True),
            ("# Breaking changes\nNone.", True),
            (valid, False),
            (valid.replace("core", "bindings/unknown"), True),
            (valid.replace("core", "core, core"), True),
            (valid.replace("core", "core, rust"), True),
            (valid.replace("Use the new API.", ""), True),
            (valid.replace("Use the new API.", "TODO"), True),
            (valid + "\n# Breaking changes\n", True),
        ):
            with self.subTest(body=body), self.assertRaises(ValueError):
                impact.breaking_declaration(
                    self.pull(body, labeled), impact.package_versions().keys()
                )

    def test_check_command_handles_real_event_file(self):
        declaration = (
            "# Breaking changes\nAffected packages: {}\nMigration:\nUse the new API."
        )
        with tempfile.TemporaryDirectory() as directory:
            event = Path(directory) / "event.json"
            env = os.environ | {"GITHUB_EVENT_PATH": str(event)}
            for pull, error in (
                (self.pull(), None),
                (self.pull(declaration.format("bindings/zig"), True), None),
                (self.pull(declaration.format("bindings/ocaml"), True), None),
                (self.pull(declaration.format("bindings/go"), True), None),
                (
                    self.pull(declaration.format("bindings/unknown"), True),
                    "invalid affected packages: bindings/unknown",
                ),
                (
                    self.pull(labeled=True),
                    "breaking-changes requires affected packages and migration instructions",
                ),
            ):
                with self.subTest(pull=pull):
                    event.write_text(
                        json.dumps({"pull_request": pull}), encoding="utf-8"
                    )
                    result = subprocess.run(
                        ["python3", "dev/scripts/release_impact.py", "check"],
                        env=env,
                        capture_output=True,
                        text=True,
                        encoding="utf-8",
                        check=False,
                    )
                    if error is None:
                        self.assertEqual(result.returncode, 0, result.stderr)
                    else:
                        self.assertNotEqual(result.returncode, 0)
                        self.assertIn(error, result.stderr)

    def test_main_reads_utf8_github_event_json(self):
        pull = self.pull(
            "# Breaking changes\nAffected packages: bindings/go\nMigration:\n"
            "- Replace Foo\u2122 \u2014 don\u2019t truncate\u2026\n",
            True,
        )
        with tempfile.TemporaryDirectory() as directory:
            event = Path(directory) / "event.json"
            event.write_text(
                json.dumps({"pull_request": pull}, ensure_ascii=False),
                encoding="utf-8",
            )
            env = {"GITHUB_EVENT_PATH": str(event)}
            with (
                patch.dict(os.environ, env),
                patch("sys.argv", ["release_impact.py", "check"]),
                patch("builtins.print"),
            ):
                impact.main()
            with (
                patch.dict(os.environ, env),
                patch(
                    "sys.argv",
                    [
                        "release_impact.py",
                        "semver-targets",
                        "--base-ref",
                        "origin/main",
                        "--baseline",
                        "v0.60.0",
                    ],
                ),
                patch.object(
                    impact, "semver_targets", return_value={"should_run": False}
                ) as targets,
                patch("builtins.print"),
            ):
                impact.main()
                self.assertEqual(targets.call_args.kwargs["pull"], pull)

    def test_prepare_reads_and_writes_utf8_plan_and_versions(self):
        sha = "a" * 40
        migration = "Replace Foo\u2122 \u2014 don\u2019t truncate\u2026"
        reason = "Depends on Foo\u2122 \u2014 see notes\u2026"
        plan = {
            "baseline": "v0.59.1",
            "source": sha,
            "pulls": [
                {
                    "number": 1,
                    "url": "https://github.com/apache/opendal/pull/1",
                    "breaking": {
                        "packages": ["bindings/go"],
                        "migration": migration,
                    },
                }
            ],
        }
        versions = [
            {
                "package": "bindings/go",
                "previous": "0.1.0",
                "configured": "0.1.0",
                "target": "0.2.0",
                "breaking": True,
                "public_dependency_reason": reason,
            }
        ]
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "plan.json"
            path.write_text(json.dumps(plan, ensure_ascii=False), encoding="utf-8")

            def write_report(args, **kwargs):
                Path(args[args.index("--report") + 1]).write_text(
                    json.dumps(versions, ensure_ascii=False), encoding="utf-8"
                )

            buffer = io.BytesIO()
            stdout = io.TextIOWrapper(buffer, encoding="gbk")
            with (
                patch.object(impact, "PLAN_PATH", str(path)),
                patch.object(release, "command", return_value=sha),
                patch.object(impact, "collect_plan") as collect,
                patch.object(impact.subprocess, "run", side_effect=write_report),
                patch("sys.stdout", stdout),
            ):
                impact.prepare("v0.59.1", sha)
                stdout.flush()
                collect.assert_not_called()

            rendered = buffer.getvalue().decode("gbk")
            self.assertIn("Replace Foo? \u2014 don\u2019t truncate\u2026", rendered)
            self.assertIn("Depends on Foo? \u2014 see notes\u2026", rendered)

            written_bytes = path.read_bytes()
            self.assertTrue(written_bytes.endswith(b"\n"))
            self.assertNotIn(b"\r\n", written_bytes)
            written = json.loads(written_bytes.decode("utf-8"))
            self.assertEqual(written["pulls"][0]["breaking"]["migration"], migration)
            self.assertEqual(written["versions"][0]["public_dependency_reason"], reason)

    def test_collection_uses_exact_merged_main_commit(self):
        sha = "a" * 40
        pull = self.pull(
            "# Breaking changes\nAffected packages: core\nMigration:\nUse the replacement.",
            True,
        ) | {
            "number": 1,
            "html_url": "https://github.com/apache/opendal/pull/1",
            "merged_at": "now",
            "merge_commit_sha": sha,
            "base": {"ref": "main", "repo": {"full_name": release.REPO}},
        }
        unrelated = pull | {"merge_commit_sha": "b" * 40}
        with (
            patch.object(impact, "source_commits", return_value=(sha, [sha])),
            patch.object(release, "pages", return_value=[unrelated, pull]),
        ):
            plan = impact.collect_plan("v0.59.1", sha, impact.package_versions().keys())
            self.assertEqual(plan["pulls"][0]["breaking"]["packages"], ["rust"])
        with (
            patch.object(impact, "source_commits", return_value=(sha, [sha])),
            patch.object(release, "pages", return_value=[]),
            self.assertRaisesRegex(ValueError, "expected one merged main PR"),
        ):
            impact.collect_plan("v0.59.1", sha, impact.package_versions().keys())

    def test_collection_recovers_the_two_archived_compatible_pulls(self):
        for sha, number in (
            ("a003150b7a0f71ba40539eee5f29d2856c84f066", 8480),
            ("3b18186340324927e8fac7f5f8495297b55ab9ff", 8521),
        ):
            with (
                self.subTest(number=number),
                patch.object(impact, "source_commits", return_value=(sha, [sha])),
                patch.object(release, "pages", return_value=[]),
            ):
                plan = impact.collect_plan("v0.59.5", sha, impact.package_versions().keys())
                self.assertEqual(
                    plan["pulls"],
                    [
                        {
                            "number": number,
                            "url": f"https://github.com/apache/opendal/pull/{number}",
                            "commit": sha,
                            "breaking": None,
                        }
                    ],
                )

    def test_collection_checks_live_associations_for_archived_commit(self):
        sha = "a003150b7a0f71ba40539eee5f29d2856c84f066"
        migration = "Use the replacement."
        pull = self.pull(
            f"# Breaking changes\nAffected packages: core\nMigration:\n{migration}",
            True,
        ) | {
            "number": 8480,
            "html_url": "https://github.com/apache/opendal/pull/8480",
            "merged_at": "now",
            "merge_commit_sha": sha,
            "base": {"ref": "main", "repo": {"full_name": release.REPO}},
        }
        with (
            patch.object(impact, "source_commits", return_value=(sha, [sha])),
            patch.object(release, "pages", return_value=[pull]) as pages,
        ):
            packages = impact.package_versions().keys()
            plan = impact.collect_plan("v0.59.5", sha, packages)
            self.assertEqual(
                plan["pulls"][0]["breaking"],
                {"packages": ["rust"], "migration": migration},
            )
            for associations, error in (
                ([pull | {"body": ""}], "PR #8480: breaking-changes requires"),
                ([pull, pull | {"number": 1}], "found 2"),
                ([pull | {"merge_commit_sha": "b" * 40}], "found 0"),
            ):
                with self.subTest(associations=associations), self.assertRaisesRegex(
                    ValueError, error
                ):
                    pages.return_value = associations
                    impact.collect_plan("v0.59.5", sha, packages)

    def test_release_range_starts_at_published_source_despite_squashed_sync(self):
        with tempfile.TemporaryDirectory() as directory:

            def git(*args):
                return subprocess.check_output(
                    ["git", *args], cwd=directory, text=True, encoding="utf-8"
                ).strip()

            git("init", "-q", "-b", "main")
            git("config", "user.name", "Test")
            git("config", "user.email", "test@example.invalid")

            def commit(message):
                git("add", ".")
                git(
                    "-c",
                    "commit.gpgsign=false",
                    "commit",
                    "--allow-empty",
                    "-qm",
                    message,
                )
                return git("rev-parse", "HEAD")

            base = commit("Released source")
            git("checkout", "-qb", "candidate")
            commit("Mechanical preparation")
            git("-c", "tag.gpgsign=false", "tag", "v0.59.1")
            plan_path = Path(directory) / impact.PLAN_PATH
            plan_path.parent.mkdir()
            plan_path.write_text(json.dumps({"source": base}), encoding="utf-8")
            commit("Candidate with a frozen plan")
            git("-c", "tag.gpgsign=false", "tag", "v0.59.2")
            git("checkout", "-q", "main")
            fix = commit("Next PR")
            sync = commit("Squashed version sync")
            with patch.object(
                release, "command", side_effect=lambda *args: git(*args[1:])
            ):
                for baseline in ("v0.59.1", "v0.59.2"):
                    self.assertEqual(
                        impact.source_commits(baseline, sync), (sync, [fix, sync])
                    )

    def test_prepare_collects_migrations_and_scopes_breaking_versions(self):
        sha = "a" * 40
        zig_migration = (
            '- Update imports.\n\n```zig\nconst od = @import("opendal");\n```'
        )
        go_migration = '- Update constructors.\n\n```go\nop, err := NewOperator("memory", nil)\n```'
        ocaml_migration = "Include `Opendal.Operator.Metadata` in wrappers."
        for affected, migration, breaking_args in (
            ("bindings/haskell", "Use `deleteOpWith` for recursive deletion.", []),
            ("bindings/zig", zig_migration, []),
            ("bindings/ocaml", ocaml_migration, []),
            ("integrations/dav-server", "Create the parent before PUT.", []),
            (
                "integrations/dav-server, integrations/object_store, "
                "integrations/parquet, integrations/unftp-sbe",
                "Replace path dependencies with published crates.",
                [],
            ),
            ("bindings/go", go_migration, ["--breaking", "bindings/go"]),
            (
                "bindings/go, bindings/ocaml, bindings/zig, bindings/python",
                go_migration,
                ["--breaking", "bindings/go", "--breaking", "bindings/python"],
            ),
            ("bindings/unknown", go_migration, None),
        ):
            pull = self.pull(
                f"# Breaking changes\nAffected packages: {affected}\nMigration:\n{migration}",
                True,
            ) | {
                "number": 7,
                "html_url": "https://github.com/apache/opendal/pull/7",
                "merged_at": "now",
                "merge_commit_sha": sha,
                "base": {"ref": "main", "repo": {"full_name": release.REPO}},
            }

            def write_report(args, expected_breaking=breaking_args, **kwargs):
                self.assertEqual(args[:7], ["uv", "run", "--locked", "--project", "dev", "odev", "update-version"])
                report_index = args.index("--report") + 1
                self.assertEqual(args[report_index + 1 :], expected_breaking)
                versions = [
                    {
                        "package": "bindings/go",
                        "previous": None,
                        "target": "0.2.0",
                        "configured": "0.2.0",
                        "breaking": "bindings/go" in expected_breaking,
                    }
                ]
                Path(args[report_index]).write_text(
                    json.dumps(versions), encoding="utf-8"
                )

            with (
                self.subTest(affected=affected),
                tempfile.TemporaryDirectory() as directory,
                patch.object(
                    impact, "PLAN_PATH", str(Path(directory) / impact.PLAN_PATH)
                ),
                patch.object(release, "command", return_value=sha),
                patch.object(
                    impact.inventory, "versions_at",
                    return_value={
                        f"integrations/{name}": "0.1.0"
                        for name in ("dav-server", "object_store", "parquet", "unftp-sbe")
                    },
                ),
                patch.object(impact, "source_commits", return_value=(sha, [sha])),
                patch.object(release, "pages", return_value=[pull]),
                patch.object(
                    impact.subprocess, "run", side_effect=write_report
                ) as update,
            ):
                path = Path(impact.PLAN_PATH)
                if breaking_args is None:
                    with self.assertRaisesRegex(
                        ValueError, "PR #7: invalid affected packages: bindings/unknown"
                    ):
                        impact.prepare("v0.59.1", sha)
                    update.assert_not_called()
                    self.assertFalse(path.exists())
                    continue

                impact.prepare("v0.59.1", sha)
                update.assert_called_once()
                plan = json.loads(path.read_text(encoding="utf-8"))
                self.assertEqual(
                    plan["pulls"][0]["breaking"],
                    {"packages": sorted(affected.split(", ")), "migration": migration},
                )
                notes = impact.render_plan(plan)
                self.assertIn(migration, notes)
                self.assertIn("| bindings/go | New package | 0.2.0 |", notes)
                self.assertNotIn("`bindings/go` (no standalone artifact", notes)
                for name in affected.split(", "):
                    if name.startswith("integrations/"):
                        self.assertIn(f"`{name}` (no standalone artifact in this release)", notes)

    def test_prepare_passes_scoped_breaking_and_reuses_frozen_declarations(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "plan.json"
            sha = "a" * 40
            plan = {
                "baseline": "v0.59.1",
                "source": sha,
                "pulls": [
                    {
                        "number": 1,
                        "url": "url",
                        "breaking": {
                            "packages": ["core"],
                            "migration": "Use replacement",
                        },
                    },
                    {
                        "number": 2,
                        "url": "url",
                        "breaking": {
                            "packages": ["core"],
                            "migration": "Update callers",
                        },
                    },
                ],
            }
            path.write_text(json.dumps(plan), encoding="utf-8")

            def run(args, **kwargs):
                self.assertEqual(args.count("--breaking"), 1)
                self.assertEqual(args[-2:], ["--breaking", "rust"])
                Path(args[args.index("--report") + 1]).write_text(
                    "[]", encoding="utf-8"
                )

            with (
                patch.object(impact, "PLAN_PATH", str(path)),
                patch.object(release, "command", side_effect=[sha]),
                patch.object(impact, "collect_plan") as collect,
                patch.object(impact.subprocess, "run", side_effect=run),
            ):
                impact.prepare("v0.59.1", sha)
                collect.assert_not_called()
            self.assertEqual(
                json.loads(path.read_text(encoding="utf-8"))["pulls"], plan["pulls"]
            )

    def test_notice_reads_migration_from_candidate_not_live_pr(self):
        candidate = release.Candidate("0.60.0-rc.1", "a" * 40)
        plan = {
            "versions": [
                {
                    "package": "core",
                    "previous": "0.59.1",
                    "configured": "0.59.1",
                    "target": "0.60.0",
                    "breaking": True,
                    "public_dependency_reason": None,
                }
            ],
            "pulls": [
                {
                    "number": 12,
                    "url": "https://github.com/apache/opendal/pull/12",
                    "breaking": {
                        "packages": [
                            "bindings/go",
                            "bindings/ocaml",
                            "bindings/zig",
                            "core",
                        ],
                        "migration": 'Use `NewOperator("memory", nil)` for Go.',
                    },
                }
            ],
        }
        content = {"content": base64.b64encode(json.dumps(plan).encode()).decode()}
        with (
            patch.object(release, "api", return_value=content) as api,
            patch.object(
                release, "discussion", return_value={"id": "discussion"}
            ) as discussion,
            patch.object(release, "comment_once"),
        ):
            release.notice(
                candidate,
                {
                    "version": candidate.version,
                    "phase": "release_candidate_draft",
                    "latest_revision_number": "00001",
                },
            )
            body = discussion.call_args.args[1]
            self.assertIn("0.60.0", body)
            self.assertIn('Use `NewOperator("memory", nil)` for Go.', body)
            components = ("bindings/go", "bindings/ocaml", "bindings/zig")
            affected = ", ".join(
                f"`{component}` (no standalone artifact in this release)"
                for component in components
            )
            self.assertIn(f"{affected}, `core`", body)
            self.assertIn(candidate.sha, api.call_args.args[0])

    def test_core_breaking_window_follows_cargo_compatibility_line(self):
        for configured, baseline, expected in (
            ("0.60.0", "v0.60.0", False),
            ("0.60.0", "v0.60.1", False),
            ("0.60.1", "v0.60.1", False),
            ("0.61.0", "v0.60.0", True),
            ("0.61.0", "v0.60.1", True),
            ("0.61.0", "v0.61.0", False),
            ("1.0.0", "v0.60.1", True),
            ("1.1.0", "v1.0.0", False),
            ("2.0.0", "v1.2.3", True),
        ):
            with self.subTest(configured=configured, baseline=baseline):
                self.assertEqual(
                    impact.core_breaking_allowed(configured, baseline), expected
                )

    def test_check_gates_core_breaking_only_when_window_is_closed(self):
        core_pull = self.pull(
            "# Breaking changes\nAffected packages: core\nMigration:\nUse the new API.",
            True,
        )
        binding_pull = self.pull(
            "# Breaking changes\nAffected packages: bindings/dotnet\nMigration:\nUpdate callers.",
            True,
        )
        removed = self.pull(
            "# Breaking changes\nAffected packages: integrations/dav-server\n"
            "Migration:\nUse the community repository.",
            True,
        )
        with patch.object(impact.inventory, "versions_at", return_value={"core": "0.60.0"}):
            with self.assertRaisesRegex(ValueError, "invalid affected packages"):
                impact.check_pull(removed, base_ref="origin/main")
            with self.assertRaisesRegex(
                ValueError,
                r"core breaking changes are closed on the 0\.60\.x release line.*bump rust to 0\.61\.0",
            ):
                impact.check_pull(core_pull, baseline="v0.60.0", base_ref="origin/main")
            self.assertEqual(
                impact.check_pull(
                    binding_pull, baseline="v0.60.0", base_ref="origin/main"
                )["packages"],
                ["bindings/dotnet"],
            )
        with patch.object(
            impact.inventory,
            "versions_at",
            return_value={"rust": "0.61.0", "integrations/dav-server": "0.8.0"},
        ):
            self.assertEqual(
                impact.check_pull(removed, base_ref="origin/main")["packages"],
                ["integrations/dav-server"],
            )
            self.assertEqual(
                impact.check_pull(core_pull, baseline="v0.60.0", base_ref="origin/main")[
                    "packages"
                ],
                ["rust"],
            )

    def test_prepare_blocks_core_breaking_when_window_is_closed(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "plan.json"
            sha = "a" * 40
            plan = {
                "baseline": "v0.60.0",
                "source": sha,
                "pulls": [
                    {
                        "number": 1,
                        "url": "url",
                        "breaking": {
                            "packages": ["core"],
                            "migration": "Use replacement",
                        },
                    }
                ],
            }
            path.write_text(json.dumps(plan), encoding="utf-8")
            with (
                patch.object(impact, "PLAN_PATH", str(path)),
                patch.object(release, "command", return_value=sha),
                patch.object(impact, "package_versions", return_value={"rust": "0.60.0"}),
                patch.object(impact.subprocess, "run") as update,
                self.assertRaisesRegex(
                    ValueError, "core breaking changes are closed on the 0.60.x release line"
                ),
            ):
                impact.prepare("v0.60.0", sha)
            update.assert_not_called()

    def test_semver_targets_compares_changed_published_crate_names(self):
        script = Path(impact.__file__).resolve()
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            event = root / "event.json"

            def git(*args):
                release.command("git", *args, cwd=root)

            def write(path, content):
                file = root / path
                file.parent.mkdir(parents=True, exist_ok=True)
                file.write_text(content, encoding="utf-8")

            def library(directory, name, publish=True):
                write(
                    f"core/{directory}/Cargo.toml",
                    f'[package]\nname = "{name}"\nversion = "0.1.0"\n'
                    f"publish = {str(publish).lower()}\n",
                )
                write(f"core/{directory}/src/lib.rs", "")

            def plan(base, baseline, pull=None):
                event.write_text(
                    json.dumps({"pull_request": pull}), encoding="utf-8"
                )
                result = subprocess.run(
                    [
                        "python3",
                        str(script),
                        "semver-targets",
                        "--base-ref",
                        base,
                        "--baseline",
                        baseline,
                    ],
                    cwd=root,
                    env=os.environ | {"GITHUB_EVENT_PATH": str(event)},
                    capture_output=True,
                    text=True,
                    encoding="utf-8",
                    check=False,
                )
                self.assertEqual(result.returncode, 0, result.stderr)
                return dict(line.split("=", 1) for line in result.stdout.splitlines())

            git("init", "--quiet")
            git("config", "user.name", "Test")
            git("config", "user.email", "test@example.com")
            git("config", "commit.gpgsign", "false")
            write(
                impact.inventory.LEGACY_PATH,
                'make_package("core", "0.60.0")\nmake_package("integrations/dav-server", "0.8.0")\n',
            )
            write(
                "core/Cargo.toml",
                '[workspace]\nmembers = ["core", "layers/*", "services/*"]\n'
                '[package]\nname = "opendal"\nversion = "0.60.0"\n',
            )
            write("core/src/lib.rs", "")
            library("core", "opendal-core")
            library("layers/mime-guess", "opendal-layer-mime-guess")
            library("layers/renamed", "opendal-layer-old-name")
            library("layers/deleted", "opendal-layer-deleted")
            library("layers/unchanged", "opendal-layer-unchanged")
            library("layers/private", "opendal-layer-private", publish=False)
            library("services/hdfs", "opendal-service-hdfs")
            git("add", "core", "dev")
            git("commit", "-qm", "Base workspace")
            self.assertEqual(plan("HEAD", "unused")["should_run"], "false")

            git("mv", "core/layers/mime-guess", "core/layers/mime-guess-moved")
            git("rm", "-qr", "core/layers/deleted")
            library("layers/renamed", "opendal-layer-new-name")
            library("layers/new", "opendal-layer-new")
            write("core/layers/private/src/lib.rs", "pub fn added() {}\n")
            write("core/services/hdfs/src/lib.rs", "pub fn added() {}\n")
            git("add", "core")
            git("commit", "-qm", "Change workspace members and libraries")

            closed = plan("HEAD^", "v0.60.0")
            self.assertEqual(
                closed["packages"], "opendal-layer-mime-guess opendal-service-hdfs"
            )
            self.assertEqual(closed["should_run"], "true")
            self.assertEqual(closed["allowed"], "false")
            self.assertEqual(closed["need_java"], "true")

            write("core/core/src/lib.rs", "pub fn added() {}\n")
            git("rm", impact.inventory.LEGACY_PATH)
            write(impact.INVENTORY_PATH, '[[packages]]\npath = "core"\nversion = "0.60.0"\n')
            git("add", "core", "dev")
            git("commit", "-qm", "Change opendal-core")

            open_undeclared = plan("HEAD^", "v0.59.0", self.pull())
            self.assertEqual(open_undeclared["packages"], "opendal opendal-core")
            self.assertEqual(open_undeclared["should_run"], "true")
            core_pull = self.pull(
                "# Breaking changes\nAffected packages: core, integrations/dav-server\nMigration:\nUpdate callers.",
                True,
            )
            open_declared = plan("HEAD^", "v0.59.0", core_pull)
            self.assertEqual(open_declared["allowed"], "true")
            self.assertEqual(open_declared["core_declared"], "true")
            self.assertEqual(open_declared["should_run"], "false")
            self.assertEqual(plan("HEAD^", "v0.60.0", core_pull)["should_run"], "true")

            git("mv", "core", "rust")
            write(impact.INVENTORY_PATH, '[[packages]]\npath = "rust"\nversion = "0.60.0"\n')
            write(
                "rust/Cargo.toml",
                '[workspace]\nmembers = ["opendal", "core", "layers/*", "services/*"]\n',
            )
            write("rust/opendal/Cargo.toml", '[package]\nname = "opendal"\nversion = "0.60.0"\n')
            git("mv", "rust/src", "rust/opendal/src")
            git("add", "rust", "dev")
            git("commit", "-qm", "Move Rust workspace and split the facade")
            moved = plan("HEAD^", "v0.60.0")
            self.assertEqual(
                moved["packages"],
                "opendal opendal-core opendal-layer-mime-guess opendal-layer-new "
                "opendal-layer-new-name opendal-layer-unchanged opendal-service-hdfs",
            )
            for path in ("rust/Cargo.toml", "rust/opendal/src/lib.rs", "rust/core/src/lib.rs"):
                with self.subTest(path=path):
                    file = root / path
                    write(path, file.read_text() + "\n")
                    git("commit", "-qam", f"Edit {path}")
                    self.assertEqual(plan("HEAD^", "v0.60.0")["packages"], "opendal opendal-core")

    def test_semver_command_and_failure_messages(self):
        self.assertIn(
            "--default-features", impact.semver_command("opendal", "abc123")
        )
        self.assertIn("blocking", impact.semver_command("opendal", "abc123"))
        self.assertIn(
            "wasm32-unknown-unknown",
            impact.semver_command("opendal-service-opfs", "abc123"),
        )
        self.assertIn(
            "--all-features", impact.semver_command("opendal-core", "abc123")
        )

        failed = subprocess.CompletedProcess(args=[], returncode=100)
        with (
            patch.object(impact.subprocess, "run", return_value=failed),
            self.assertRaisesRegex(ValueError, "Core breaking changes are closed"),
        ):
            impact.run_semver("abc123", ["opendal-core"], allowed=False)
        with (
            patch.object(impact.subprocess, "run", return_value=failed),
            self.assertRaisesRegex(
                ValueError, "add the breaking-changes label and declare"
            ),
        ):
            impact.run_semver(
                "abc123", ["opendal-core"], allowed=True, core_declared=False
            )

        build_error = subprocess.CompletedProcess(args=[], returncode=101)
        with (
            patch.object(impact.subprocess, "run", return_value=build_error),
            self.assertRaisesRegex(
                ValueError, r"could not complete for: opendal-core \(exit 101\)"
            ) as error,
        ):
            impact.run_semver("abc123", ["opendal-core"], allowed=True)
        self.assertNotIn("breaking-changes", str(error.exception))


if __name__ == "__main__":
    unittest.main()
