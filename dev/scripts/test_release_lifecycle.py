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

"""Release lifecycle contracts at GitHub/ATR and Git boundaries."""

import base64
import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
import urllib.error
from pathlib import Path
from unittest.mock import patch

import release_go
import release_lifecycle as release
from release_test_signing import local_signing_identity


class LifecycleTests(unittest.TestCase):
    def setUp(self):
        self.candidate = release.Candidate("0.59.3-rc.2", "a" * 40)
        self.atr = {
            "version": self.candidate.rc,
            "phase": "release_preview",
            "vote_resolved": "2026-09-14T00:00:00",
            "voted_revision_number": "00003",
            "latest_revision_number": "00003",
            "download_path_suffix": "",
            "current_vote_seq": 1,
        }

    def test_subprocess_output_decodes_utf8_under_c_locale(self):
        with tempfile.TemporaryDirectory() as directory:
            fake_gh = Path(directory, "gh")
            fake_gh.write_text(
                "#!/bin/sh\nprintf '{\"message\":\"\\345\\217\\221\\345\\270\\203\"}'\n",
                encoding="ascii",
            )
            fake_gh.chmod(0o755)
            script = """
import sys
import release_lifecycle as release

expected = chr(0x53d1) + chr(0x5e03)
actual = release.command(
    sys.executable,
    "-c",
    "import sys; sys.stdout.buffer.write(bytes([0xe5, 0x8f, 0x91, 0xe5, 0xb8, 0x83]))",
)
assert actual == expected, actual
assert release.api("example") == {"message": expected}
print("ok")
"""
            environment = os.environ | {
                "LC_ALL": "C",
                "LANG": "C",
                "PYTHONUTF8": "0",
                "PATH": f"{directory}:/usr/bin:/bin",
                "PYTHONPATH": str(Path(release.__file__).parent),
            }
            result = subprocess.run(
                [sys.executable, "-c", script],
                env=environment,
                capture_output=True,
                text=True,
                encoding="utf-8",
                check=False,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(result.stdout.strip(), "ok")

    def test_rc_branch_and_tag_must_agree(self):
        with (
            patch.object(release, "ref_sha", side_effect=["a" * 40, "b" * 40]),
            self.assertRaisesRegex(ValueError, "disagree"),
        ):
            release.Candidate.load("0.59.3-rc.2")
        for rc in ("0.59.3", "0.59.3-rc.0", "../main"):
            with self.subTest(rc=rc), self.assertRaises(ValueError):
                release.Candidate(rc, "a" * 40)

    def test_discovery_excludes_legacy_candidates_and_final_branches(self):
        refs = [
            {"ref": "refs/heads/release-candidates/weekly-34560096534-1"},
            {"ref": "refs/heads/releases/0.59.3"},
            {"ref": "refs/heads/releases/0.59.3-rc.1"},
        ]
        with patch.object(release, "pages", return_value=refs) as pages:
            self.assertEqual(release.candidates(), ["0.59.3-rc.1"])
            pages.assert_called_once_with(
                "repos/apache/opendal/git/matching-refs/heads/releases/"
            )

    def test_only_resolved_passed_votes_can_publish(self):
        for phase, resolved, expected in (
            ("release_candidate_draft", None, False),
            ("release_candidate", "now", False),
            ("release_preview", None, False),
            ("release_preview", "now", True),
            ("release", "now", True),
        ):
            with self.subTest(phase=phase, resolved=resolved):
                self.assertEqual(
                    release.passed({"phase": phase, "vote_resolved": resolved}),
                    expected,
                )
        with (
            patch.object(
                release.Candidate, "atr", return_value={"phase": "release_candidate"}
            ),
            patch.object(release, "final_refs") as refs,
        ):
            with self.assertRaisesRegex(ValueError, "not resolved"):
                release.publish(self.candidate)
            refs.assert_not_called()

    def test_withdrawn_vote_and_approved_revision_select_only_the_second_git_rc(self):
        first = release.Candidate("0.60.0-rc.1", "a" * 40)
        second = release.Candidate("0.60.0-rc.2", "b" * 40)
        artifacts = {
            number: {"package.asc": "sha3-256:" + digest * 64}
            for number, digest in [("00004", "c"), ("00009", "d")]
        }
        statuses = {
            candidate.sha: [
                candidate.revision_status(number, artifacts[number])
                | {"creator": {"login": "github-actions[bot]"}}
            ]
            for candidate, number in [(first, "00004"), (second, "00009")]
        }
        state = self.atr | {
            "project_key": "opendal",
            "version": second.version,
            "phase": "release_candidate",
            "voted_revision_number": "00004",
            "latest_revision_number": "00004",
            "vote_resolved": None,
            "commit_hash": "f" * 40,
        }

        def atr_read(url):
            if url.endswith("/" + second.version):
                return {"release": state.copy()}
            if "/manifest/" in url:
                number = url.rsplit("/", 1)[1]
                return {
                    "project": "opendal",
                    "version": second.version,
                    "revision": number,
                    "files": [
                        {"path": k, "digest": v} for k, v in artifacts[number].items()
                    ],
                }
            raise urllib.error.HTTPError(
                url, 404, "No such long-version release", {}, None
            )

        with (
            tempfile.TemporaryDirectory() as directory,
            patch.dict(os.environ, {"GITHUB_OUTPUT": str(Path(directory, "outputs"))}),
            patch.object(release, "candidates", return_value=[first.rc, second.rc]),
            patch.object(
                release,
                "ref_sha",
                side_effect=lambda kind, name: (
                    first.sha if name.endswith(first.rc) else second.sha
                ),
            ),
            patch.object(release, "request_json", side_effect=atr_read),
            patch.object(
                release, "pages", side_effect=lambda path: statuses[path.split("/")[4]]
            ),
            patch.object(release, "notice") as notice,
            patch.object(
                release,
                "final_refs",
                side_effect=InterruptedError("observed final refs"),
            ) as refs,
        ):
            release.sync()
            self.assertEqual(notice.call_args.args[0], first)
            state.update(
                phase="release_candidate_draft",
                latest_revision_number="00009",
                voted_revision_number=None,
            )
            release.sync()
            self.assertEqual(notice.call_args.args[0], second)
            state.update(
                phase="release_preview",
                voted_revision_number="00009",
                latest_revision_number="00012",
                vote_resolved="now",
            )
            release.sync()
            with self.assertRaisesRegex(ValueError, "does not match"):
                release.publish(first)
            refs.assert_not_called()
            with self.assertRaises(InterruptedError):
                release.publish(second)
            refs.assert_called_once_with(second)
            state.update(phase="release", latest_revision_number=None)
            release.sync()
            self.assertEqual(
                Path(directory, "outputs").read_text(encoding="utf-8").splitlines(),
                [
                    "candidates=[]",
                    "candidates=[]",
                    'candidates=["0.60.0-rc.2"]',
                    'candidates=["0.60.0-rc.2"]',
                ],
            )
            artifacts["00009"]["extra.asc"] = "sha3-256:" + "0" * 64
            with self.assertRaisesRegex(RuntimeError, "no Git RC matches"):
                release.sync()
            with self.assertRaisesRegex(ValueError, "does not match"):
                release.publish(second)
            self.assertEqual(refs.call_count, 1)

    def test_existing_long_version_uses_its_own_vote(self):
        legacy = self.atr | {"project_key": "opendal", "commit_hash": "f" * 40}
        shared = f"{release.ATR}/api/release/get/opendal/{self.candidate.version}"
        with patch.object(
            release,
            "request_json",
            side_effect=[
                urllib.error.HTTPError(shared, 404, "Not found", {}, None),
                {"release": legacy},
            ],
        ) as get:
            self.assertEqual(self.candidate.atr(), legacy)
            get.assert_called_with(
                f"{release.ATR}/api/release/get/opendal/{self.candidate.rc}"
            )

    def test_conflicting_final_ref_cannot_be_replaced(self):
        with (
            patch.object(release, "ref_sha", side_effect=["b" * 40, None]),
            patch.object(release, "command") as command,
        ):
            with self.assertRaisesRegex(ValueError, "another commit"):
                release.final_refs(self.candidate)
            command.assert_not_called()
        with (
            patch.object(release, "ref_sha", return_value="a" * 40),
            patch.object(release, "command") as command,
        ):
            release.final_refs(self.candidate)
            command.assert_not_called()

    @patch.object(release_go.GoRelease, "at", return_value=None)
    def test_partial_dispatch_resumes_only_missing_workflows(self, inventory):
        done = {
            "headSha": "a" * 40,
            "event": "workflow_dispatch",
            "status": "completed",
            "conclusion": "success",
        }
        with (
            patch.object(release, "api", return_value={"state": "active"}),
            patch.object(
                release,
                "workflow_runs",
                side_effect=lambda w, ref: [] if w == "release_python.yml" else [done],
            ),
            patch.object(release, "dispatch") as dispatch,
        ):
            self.assertFalse(release.publish_builds(self.candidate))
            dispatch.assert_called_once_with("release_python.yml", "v0.59.3", {})
        with (
            patch.object(release, "api", return_value={"state": "disabled_manually"}),
            patch.object(release, "dispatch") as dispatch,
        ):
            self.assertTrue(release.publish_builds(self.candidate))
            dispatch.assert_not_called()

    @patch.object(release_go.GoRelease, "at", return_value=None)
    def test_failed_publication_requires_existing_run_recovery(self, inventory):
        failed = {
            "headSha": "a" * 40,
            "event": "workflow_dispatch",
            "status": "completed",
            "conclusion": "failure",
            "url": "https://example.invalid/run",
        }
        with (
            patch.object(release, "api", return_value={"state": "active"}),
            patch.object(release, "workflow_runs", return_value=[failed]),
            patch.object(release, "dispatch") as dispatch,
        ):
            with self.assertRaisesRegex(RuntimeError, "Rerun failed"):
                release.publish_builds(self.candidate)
            dispatch.assert_not_called()

    def test_optional_distribution_does_not_block_source_publication(self):
        for outcome in (False, RuntimeError("Dart publication failed")):
            with self.subTest(outcome=outcome):

                def distribute(candidate, outcome=outcome):
                    created = [
                        call.args[1]
                        for call in github.call_args_list
                        if call.args[0] == "repos/apache/opendal/releases"
                    ]
                    self.assertEqual(len(created), 1)
                    self.assertEqual(created[0]["name"], "v0.59.3")
                    self.assertEqual(created[0]["tag_name"], "v0.59.3")
                    self.assertFalse(created[0]["generate_release_notes"])
                    github.assert_any_call(
                        "repos/apache/opendal/releases/generate-notes",
                        {"tag_name": "v0.59.3", "previous_tag_name": "v0.59.2"},
                    )
                    self.assertEqual(
                        http.call_args.args[0],
                        f"{release.ATR}/api/publisher/release/announce",
                    )
                    sync_pr.assert_called_once()
                    if isinstance(outcome, Exception):
                        raise outcome
                    return outcome

                with (
                    patch.object(
                        release.Candidate,
                        "atr",
                        side_effect=[self.atr, self.atr | {"phase": "release"}],
                    ),
                    patch.object(release, "final_refs"),
                    patch.object(release, "publish_builds", side_effect=distribute),
                    patch.object(release, "nexus_release", return_value=True) as nexus,
                    patch.object(release, "go_release", return_value=True),
                    patch.object(
                        release, "api", side_effect=[None, None, {"body": "Changes"}, None]
                    ) as github,
                    patch.object(
                        release,
                        "pages",
                        return_value=[
                            {
                                "tag_name": "v0.59.2",
                                "draft": False,
                                "prerelease": False,
                                "published_at": "2026-09-14",
                            }
                        ],
                    ),
                    patch.object(
                        release, "request_json", side_effect=[{"value": "jwt"}, {}]
                    ) as http,
                    patch.object(release, "discussion"),
                    patch.object(
                        release, "sync_versions", return_value="sync-pr"
                    ) as sync_pr,
                    patch.object(
                        release, "notice", return_value={"id": "discussion"}
                    ) as notice,
                    patch.object(release, "comment_once"),
                    patch.object(release, "cleanup") as cleanup,
                    patch.dict(
                        os.environ,
                        {
                            "ACTIONS_ID_TOKEN_REQUEST_URL": "https://example.invalid/token?request=1",
                            "ACTIONS_ID_TOKEN_REQUEST_TOKEN": "test",
                        },
                    ),
                ):
                    release.publish(self.candidate)
                    nexus.assert_called_once_with(self.candidate)
                    cleanup.assert_not_called()
                    self.assertIn("has been released", notice.call_args.args[2])
                    self.assertIn(
                        "Optional package distribution", notice.call_args.args[2]
                    )

    def test_announcement_resume_uses_external_completion_records(self):
        atr = self.atr | {"phase": "release", "latest_revision_number": None}
        with (
            patch.object(release.Candidate, "atr", return_value=atr),
            patch.object(release, "final_refs"),
            patch.object(release, "publish_builds", return_value=True),
            patch.object(release, "nexus_release", return_value=True),
            patch.object(release, "go_release", side_effect=[False, True]),
            patch.object(
                release, "api", return_value={"draft": False, "prerelease": False}
            ) as api,
            patch.object(release, "request_json") as http,
            patch.object(
                release, "discussion", return_value={"id": "discussion"}
            ) as discussion,
            patch.object(
                release, "sync_versions", return_value="https://example.invalid/pr"
            ),
            patch.object(release, "comment_once"),
            patch.object(release, "cleanup") as cleanup,
        ):
            release.publish(self.candidate)
            http.assert_not_called()  # ATR has already sent the email.
            release_lookup = "repos/apache/opendal/releases/tags/v0.59.3"
            api.assert_called_once_with(release_lookup, optional=True)
            cleanup.assert_not_called()  # Go still needs its clean consumer check.
            api.reset_mock()
            release.publish(self.candidate)
            api.assert_called_once_with(release_lookup, optional=True)
            cleanup.assert_called_once_with(self.candidate)
            notice_body = discussion.call_args.args[1]
            self.assertIn("has been released", notice_body)
            self.assertNotIn("VoteStartArgs", notice_body)
            self.assertNotIn("None", notice_body)

    def test_unpublished_notice_requires_revision(self):
        for phase in (
            "release_candidate_draft",
            "release_candidate",
            "release_preview",
        ):
            with (
                self.subTest(phase=phase),
                self.assertRaisesRegex(ValueError, "revision"),
            ):
                release.notice(
                    self.candidate,
                    self.atr
                    | {
                        "phase": phase,
                        "latest_revision_number": None,
                        "voted_revision_number": None,
                    },
                )

    def test_sync_pr_can_recover_after_branch_push(self):
        with (
            patch.object(release, "gh", return_value="[]"),
            patch.object(release, "ref_sha", return_value="a" * 40),
            patch.object(
                release, "command", return_value="https://example.invalid/pr"
            ) as command,
        ):
            self.assertEqual(
                release.sync_versions(self.candidate), "https://example.invalid/pr"
            )
            self.assertEqual(command.call_args.args[:3], ("gh", "pr", "create"))
            self.assertEqual(command.call_count, 1)

    def test_sync_versions_preserves_utf8_changelog_and_lf_newlines(self):
        original = "# v0.59.2\n\n- Support Foo\u2122 \u2014 don\u2019t truncate\u2026\n"
        expected = (
            f"# v{self.candidate.version}\n\n"
            f"- [Release notes](https://github.com/{release.REPO}/releases/tag/v{self.candidate.version})\n\n"
            f"{original}"
        )
        written = {}

        def fake_command(*args, data=None, cwd=None):
            if args[:3] == ("git", "worktree", "add"):
                (Path(args[4]) / "CHANGELOG.md").write_bytes(original.encode("utf-8"))
            elif args[:2] == ("git", "status"):
                written["changelog"] = (Path(cwd) / "CHANGELOG.md").read_bytes()
                return " M CHANGELOG.md"
            elif args[:3] == ("gh", "pr", "create"):
                return "https://example.invalid/pr"
            return ""

        with (
            patch.object(release, "gh", return_value="[]"),
            patch.object(release, "ref_sha", return_value=None),
            patch.object(release, "command", side_effect=fake_command),
        ):
            self.assertEqual(
                release.sync_versions(self.candidate), "https://example.invalid/pr"
            )
        self.assertEqual(written["changelog"], expected.encode("utf-8"))

    def test_sync_outputs_approved_candidates_even_if_another_candidate_fails(self):
        with (
            tempfile.TemporaryDirectory() as directory,
            patch.dict(os.environ, {"GITHUB_OUTPUT": f"{directory}/outputs"}),
            patch.object(
                release, "candidates", return_value=["bad", self.candidate.rc]
            ),
            patch.object(
                release.Candidate,
                "load",
                side_effect=[ValueError("bad ref"), self.candidate],
            ),
            patch.object(release.Candidate, "atr", return_value=self.atr),
            patch.object(release, "notice"),
            patch.object(release, "dispatch") as dispatch,
        ):
            with self.assertRaisesRegex(RuntimeError, "bad ref"):
                release.sync()
            self.assertEqual(
                Path(directory, "outputs").read_text(encoding="utf-8"),
                'candidates=["0.59.3-rc.2"]\n',
            )
            dispatch.assert_not_called()

    def test_sync_waits_for_upload_without_a_recorded_revision(self):
        candidate = self.candidate
        approved = release.Candidate("0.59.2-rc.1", "b" * 40)
        approved_release = self.atr | {"project_key": "opendal", "version": approved.rc}

        def atr_read(url):
            if url == f"{release.ATR}/api/release/get/opendal/{approved.rc}":
                return {"release": approved_release}
            raise urllib.error.HTTPError(url, 404, "Not found", {}, None)

        with (
            tempfile.TemporaryDirectory() as directory,
            patch.dict(
                os.environ,
                {
                    "GITHUB_OUTPUT": f"{directory}/outputs",
                    "GITHUB_EVENT_NAME": "workflow_dispatch",
                },
            ),
            patch("sys.argv", ["release_lifecycle.py", "sync"]),
            patch.object(
                release, "candidates", return_value=[candidate.rc, approved.rc]
            ),
            patch.object(
                release,
                "ref_sha",
                side_effect=lambda kind, name: (
                    candidate.sha if name.endswith(candidate.rc) else approved.sha
                ),
            ),
            patch.object(release, "pages", return_value=[]) as statuses,
            patch.object(release, "request_json", side_effect=atr_read),
            patch.object(release, "notice") as notice,
        ):
            release.main()
            expected = 'candidates=["0.59.2-rc.1"]\n'
            output = Path(directory, "outputs")
            self.assertEqual(output.read_text(encoding="utf-8"), expected)

            statuses.return_value = [
                {
                    "context": f"release/atr/{candidate.version}/00001",
                    "state": "success",
                    "description": f"{candidate.rc} {'c' * 64}",
                    "creator": {"login": "github-actions[bot]"},
                }
            ]
            with self.assertRaisesRegex(
                RuntimeError, "ATR release is missing after staging"
            ):
                release.main()
            self.assertEqual(output.read_text(encoding="utf-8"), expected * 2)
            notice.assert_not_called()

    def test_nexus_promotes_the_closed_rc_repository_and_waits_for_central(self):
        pom = '<project xmlns="http://maven.apache.org/POM/4.0.0"><version>0.49.2</version></project>'
        run = {"headSha": self.candidate.sha, "conclusion": "success", "databaseId": 42}
        for state, expected_posts in (("closed", 2), ("released", 1)):
            with (
                self.subTest(state=state),
                patch.object(release, "api", return_value={"state": "active"}),
                patch.object(release, "command", return_value=pom),
                patch.object(
                    release.urllib.request,
                    "urlopen",
                    side_effect=urllib.error.HTTPError(
                        "central", 404, "missing", {}, None
                    ),
                ),
                patch.object(release, "workflow_runs", return_value=[run]),
                patch.object(
                    release,
                    "gh",
                    return_value="deployByRepositoryId/orgapacheopendal-1090/",
                ),
                patch.object(
                    release,
                    "request_json",
                    side_effect=[
                        {"type": state, "transitioning": False},
                        None,
                    ],
                ) as http,
                patch.dict(
                    os.environ, {"NEXUS_USER": "test", "NEXUS_PASSWORD": "test"}
                ),
            ):
                self.assertFalse(release.nexus_release(self.candidate))
                self.assertEqual(http.call_count, expected_posts)
                if state == "closed":
                    self.assertEqual(
                        http.call_args.args[1]["data"]["stagedRepositoryIds"],
                        ["orgapacheopendal-1090"],
                    )

    def test_github_release_body_limit(self):
        announcement = "Apache OpenDAL 0.59.3 is now available.\n"
        plan = {"baseline": "v0.59.1"}
        version_notes = "Package versions and migration notes.\n"
        curated = announcement + "\n" + version_notes
        changelog = "\nFull Changelog: https://github.com/apache/opendal/compare/v0.59.1...v0.59.3"
        generated = "é" * (125_000 - len(curated) - 1)
        overflow_prefix = announcement + changelog + "\n\n```text\n"
        cases = (
            ("at limit", version_notes, generated, curated + "\n" + generated),
            ("over limit", version_notes, generated + "é", curated + changelog),
            (
                "version notes over limit",
                "```text\n" + "é" * 125_000,
                "Changes",
                overflow_prefix + "é" * (124_999 - len(overflow_prefix)) + "…",
            ),
        )
        for case, versions, notes, expected in cases:
            with (
                self.subTest(case=case),
                patch.object(release, "release_plan", return_value=plan),
                patch.object(release, "render_plan", return_value=versions),
                patch.object(
                    release, "api", side_effect=[None, {"body": notes}, None]
                ) as github,
            ):
                release.publish_github_release(self.candidate, announcement)
                payload = github.call_args.args[1]
                self.assertEqual(payload["body"], expected)
                self.assertFalse(payload["generate_release_notes"])

    def test_new_announcement_uses_approved_atr_revision_and_waits_for_confirmation(
        self,
    ):
        plan = {
            "baseline": "v0.59.2",
            "versions": [
                {
                    "package": "core",
                    "previous": "0.59.2",
                    "configured": "0.59.2",
                    "target": "0.59.3",
                    "breaking": False,
                    "public_dependency_reason": None,
                }
            ],
            "pulls": [
                {
                    "number": 7,
                    "url": "https://github.com/apache/opendal/pull/7",
                    "breaking": {
                        "packages": ["bindings/zig"],
                        "migration": "Update Zig imports.\n\nThen rebuild the application.",
                    },
                },
                {
                    "number": 8,
                    "url": "https://github.com/apache/opendal/pull/8",
                    "breaking": {
                        "packages": ["bindings/ocaml"],
                        "migration": "Include the generated Metadata module in wrappers.",
                    },
                },
            ],
        }
        content = {"content": base64.b64encode(json.dumps(plan).encode()).decode()}
        with (
            patch.object(
                release.Candidate,
                "atr",
                side_effect=[self.atr, self.atr | {"phase": "release"}],
            ),
            patch.object(release, "final_refs"),
            patch.object(release, "publish_builds", return_value=True),
            patch.object(release, "nexus_release", return_value=True),
            patch.object(release_go.GoRelease, "at", return_value=None),
            patch.object(
                release, "api", side_effect=[None, content, {"body": "Changes"}, None]
            ) as github,
            patch.object(
                release, "request_json", side_effect=[{"value": "test-jwt"}, {}]
            ) as http,
            patch.object(release, "discussion"),
            patch.object(
                release, "sync_versions", return_value="https://example.invalid/pr"
            ),
            patch.object(release, "notice", return_value={"id": "discussion"}),
            patch.object(release, "comment_once"),
            patch.object(release, "cleanup") as cleanup,
            patch.dict(
                os.environ,
                {
                    "ACTIONS_ID_TOKEN_REQUEST_URL": "https://example.invalid/token?request=1",
                    "ACTIONS_ID_TOKEN_REQUEST_TOKEN": "test",
                },
            ),
        ):
            release.publish(self.candidate)
            self.assertEqual(
                http.call_args.args[0], f"{release.ATR}/api/publisher/release/announce"
            )
            notes = github.call_args.args[1]["body"]
            self.assertIn("`bindings/zig` (no standalone artifact in this release)", notes)
            self.assertIn("Update Zig imports.\n\nThen rebuild the application.", notes)
            self.assertIn(
                "`bindings/ocaml` (no standalone artifact in this release)", notes
            )
            self.assertIn("Include the generated Metadata module in wrappers.", notes)
            self.assertIn("| core | 0.59.2 | 0.59.3 | Weekly patch |", notes)
            self.assertTrue(notes.endswith("\n\nChanges"))
            payload = http.call_args.args[1]
            self.assertEqual(payload["version"], self.candidate.rc)
            self.assertEqual(payload["revision"], "00003")
            self.assertEqual(payload["email_to"], "announce@apache.org")
            self.assertIsNone(payload["path_suffix"])
            self.assertNotIn("commit_hash", payload)
            cleanup.assert_called_once()

    def test_vote_reminder_deduplication_survives_restart(self):
        marker = "<!-- opendal-vote:0.59.3-rc.2:1 -->"
        data = [{"data": {"node": {"comments": {"nodes": [{"body": marker}]}}}}]
        with (
            patch.object(release, "gh", return_value=json.dumps(data)),
            patch.object(release, "api") as api,
        ):
            release.comment_once("discussion", marker, "Vote now")
            api.assert_not_called()

    def test_sync_preserves_legacy_discussion_and_follows_vote_phase(self):
        discussion = {
            "id": "discussion",
            "title": f"Release candidate: {self.candidate.rc}",
            "body": "Candidate uploaded; RM verification is next.",
        }
        atr = self.atr | {"phase": "release_candidate_draft", "vote_resolved": None}
        comments = []

        def github_read(*args):
            return json.dumps([{"data": {"node": {"comments": {"nodes": comments}}}}])

        def github_write(path, payload):
            self.assertIn("addDiscussionComment(", payload["query"])
            comments.append({"body": payload["variables"]["body"]})

        with (
            tempfile.TemporaryDirectory() as directory,
            patch.dict(os.environ, {"GITHUB_OUTPUT": f"{directory}/outputs"}),
            patch.object(release, "candidates", return_value=[self.candidate.rc]),
            patch.object(release.Candidate, "load", return_value=self.candidate),
            patch.object(release.Candidate, "atr", return_value=atr),
            patch.object(release, "version_notes", return_value="Package versions"),
            patch.object(
                release, "discussion_data", return_value=("repo", {}, [discussion])
            ),
            patch.object(release, "gh", side_effect=github_read),
            patch.object(release, "api", side_effect=github_write),
        ):
            release.sync()
            atr.update(phase="release_candidate", latest_revision_number="00009")
            release.sync()
            release.sync()

        self.assertEqual(len(comments), 2)
        draft, voting = (comment["body"] for comment in comments)
        self.assertIn(f"{release.ATR}/voting/opendal/0.59.3-rc.2", draft)
        self.assertIn("Set **Publish location** to `0.59.3`", draft)
        self.assertIn("Voting is now open", voting)
        self.assertIn("atr vote tabulate opendal 0.59.3-rc.2", voting)
        self.assertNotIn("Set **Publish location**", voting)
        for body in (draft, voting):
            self.assertIn("/api/release/manifest/opendal/0.59.3-rc.2/00003", body)
            self.assertIn("atr check status opendal 0.59.3-rc.2 00003", body)
            self.assertNotIn("VoteStartArgs", body)
        self.assertNotIn("00009", voting)
        self.assertEqual(
            discussion["body"], "Candidate uploaded; RM verification is next."
        )

    def test_notify_and_scheduled_sync_report_current_bound_draft_in_replies(self):
        candidate = release.Candidate("0.60.0-rc.1", self.candidate.sha)
        # Both RCs can point to the same commit. The compose status also names its RC.
        other_rc = "0.60.0-rc.2"
        files = {"package.asc": "sha3-256:" + "b" * 64}
        statuses = [
            candidate.revision_status("00001", files)
            | {"creator": {"login": "github-actions[bot]"}}
        ]
        atr = self.atr | {
            "version": candidate.version,
            "phase": "release_candidate_draft",
            "latest_revision_number": "00001",
            "voted_revision_number": None,
            "vote_resolved": None,
        }
        discussions = []
        comments = []

        def github_read(*args):
            return json.dumps([{"data": {"node": {"comments": {"nodes": comments}}}}])

        def github_write(path, payload):
            self.assertEqual(path, "graphql")
            variables = payload["variables"]
            if "createDiscussion(" in payload["query"]:
                discussion = {
                    "id": "discussion",
                    "title": variables["title"],
                    "body": variables["body"],
                }
                discussions.append(discussion)
                return {"data": {"createDiscussion": {"discussion": discussion}}}
            self.assertIn("addDiscussionComment(", payload["query"])
            self.assertEqual(variables["id"], discussions[0]["id"])
            comments.append({"body": variables["body"]})

        with (
            tempfile.TemporaryDirectory() as directory,
            patch.dict(os.environ, {"GITHUB_OUTPUT": f"{directory}/outputs"}),
            patch.object(release, "candidates", return_value=[candidate.rc, other_rc]),
            patch.object(release, "ref_sha", return_value=candidate.sha),
            patch.object(release, "atr_release", return_value=atr),
            patch.object(release, "atr_manifest", return_value=files),
            patch.object(release, "pages", return_value=statuses),
            patch.object(release, "version_notes", return_value="Package versions"),
            patch.object(
                release,
                "discussion_data",
                return_value=("repo", {"General": "general"}, discussions),
            ),
            patch.object(release, "gh", side_effect=github_read),
            patch.object(release, "api", side_effect=github_write),
        ):
            with patch(
                "sys.argv", ["release_lifecycle.py", "notify", "--rc", candidate.rc]
            ):
                release.main()
            opening = discussions[0]["body"]
            self.assertNotIn("00001", opening)
            self.assertNotIn("atr check status", opening)
            self.assertNotIn("VoteStartArgs", opening)
            self.assertIn("latest status reply", opening)
            self.assertEqual(len(comments), 1)

            with (
                patch.dict(os.environ, {"GITHUB_EVENT_NAME": "schedule"}),
                patch("sys.argv", ["release_lifecycle.py", "sync"]),
            ):
                atr["latest_revision_number"] = "00002"
                with self.assertRaisesRegex(RuntimeError, "no Git RC matches"):
                    release.main()
                self.assertEqual(len(comments), 1)
                statuses.insert(
                    0,
                    candidate.revision_status("00002", files)
                    | {"creator": {"login": "github-actions[bot]"}},
                )
                release.main()
                release.main()
                self.assertEqual(len(comments), 2)

                atr.update(
                    phase="release_candidate",
                    latest_revision_number="00009",
                    voted_revision_number="00002",
                )
                release.main()
                release.main()

        self.assertEqual(len(discussions), 1)
        self.assertEqual(discussions[0]["title"], f"Release candidate: {candidate.rc}")
        self.assertEqual(discussions[0]["body"], opening)
        self.assertEqual(len(comments), 3)
        for revision, comment in zip(("00001", "00002"), comments[:2], strict=True):
            body = comment["body"]
            self.assertIn(f"/api/release/manifest/opendal/0.60.0/{revision}", body)
            self.assertIn(f"atr check status opendal 0.60.0 {revision}", body)
            self.assertIn("task = api.vote_start(VoteStartArgs(", body)
            self.assertIn(f'revision="{revision}"', body)
            self.assertIn("automatic_resolve_when_finished=True", body)
            self.assertIn("automatic_publish_when_resolved=True", body)
        voting = comments[2]["body"]
        self.assertIn("/api/release/manifest/opendal/0.60.0/00002", voting)
        self.assertIn("atr vote tabulate opendal 0.60.0", voting)
        self.assertNotIn("VoteStartArgs", voting)

    def test_publication_status_comments_only_change_with_progress(self):
        comments = []

        def github_write(path, payload):
            self.assertIn("addDiscussionComment(", payload["query"])
            comments.append({"body": payload["variables"]["body"]})

        with (
            patch.object(release, "version_notes", return_value="Package versions"),
            patch.object(release, "discussion", return_value={"id": "discussion"}),
            patch.object(
                release,
                "gh",
                side_effect=lambda *args: json.dumps(
                    [{"data": {"node": {"comments": {"nodes": comments}}}}]
                ),
            ),
            patch.object(release, "api", side_effect=github_write),
        ):
            release.notice(self.candidate, self.atr, "Publication is running.")
            release.notice(self.candidate, self.atr, "Publication is running.")
            release.notice(
                self.candidate,
                self.atr | {"phase": "release"},
                "Publication is complete.",
            )
            release.notice(
                self.candidate,
                self.atr | {"phase": "release"},
                "Publication is complete.",
            )
        self.assertEqual(len(comments), 2)
        self.assertIn("Publication is running.", comments[0]["body"])
        self.assertIn("Publication is complete.", comments[1]["body"])
        self.assertIn("tree/releases/0.59.3)", comments[1]["body"])

    def test_baseline_does_not_require_git_ancestry(self):
        releases = [
            {
                "tag_name": "v0.59.3",
                "draft": False,
                "prerelease": False,
                "published_at": "2026-09-14",
            },
            {
                "tag_name": "v0.59.4",
                "draft": True,
                "prerelease": False,
                "published_at": "2026-09-15",
            },
            {
                "tag_name": "v0.59.4-rc.1",
                "draft": False,
                "prerelease": True,
                "published_at": "2026-09-15",
            },
        ]
        with (
            patch.object(release, "pages", return_value=releases),
            patch("sys.argv", ["release_lifecycle.py", "baseline"]),
            patch("builtins.print") as output,
        ):
            release.main()
            output.assert_called_once_with("v0.59.3")

    def test_cleanup_is_scoped_and_preserves_tags(self):
        with (
            patch.object(release, "ref_sha", return_value="a" * 40),
            patch.object(
                release, "candidates", return_value=["0.59.3-rc.1", "0.59.4-rc.1"]
            ),
            patch.object(
                release.Candidate,
                "load",
                return_value=release.Candidate("0.59.3-rc.1", "b" * 40),
            ),
            patch.object(release, "command") as command,
        ):
            release.cleanup(self.candidate)
            command.assert_called_once()
            args = command.call_args.args
            self.assertIn(":refs/heads/releases/0.59.3-rc.1", args)
            self.assertIn(
                "--force-with-lease=refs/heads/releases/0.59.3-rc.1:" + "b" * 40, args
            )
            self.assertFalse(any(":refs/tags/" in arg for arg in args))

    def test_cleanup_keeps_approved_branch_until_other_deletions_succeed(self):
        with (
            patch.object(release, "ref_sha", return_value=self.candidate.sha),
            patch.object(
                release, "candidates", return_value=[self.candidate.rc, "0.59.3-rc.1"]
            ),
            patch.object(
                release.Candidate,
                "load",
                side_effect=lambda rc: release.Candidate(rc, "a" * 40),
            ),
            patch.object(
                release, "command", side_effect=RuntimeError("branch changed")
            ) as command,
        ):
            with self.assertRaisesRegex(RuntimeError, "branch changed"):
                release.cleanup(self.candidate)
            command.assert_called_once()
            self.assertEqual(
                command.call_args.args[-1], ":refs/heads/releases/0.59.3-rc.1"
            )

    def test_real_git_signed_final_refs(self):
        with tempfile.TemporaryDirectory(
            prefix="od-ref-test-", dir="/tmp" if Path("/tmp").is_dir() else None
        ) as tmp:
            root = Path(tmp)
            remote, checkout = root / "remote.git", root / "checkout"
            with local_signing_identity(root) as identity:
                release.command("git", "init", "--template=", "--bare", str(remote))
                release.command(
                    "git", "clone", "--template=", str(remote), str(checkout)
                )
                previous = Path.cwd()
                try:
                    os.chdir(checkout)
                    release.command(
                        "git",
                        "-c",
                        "user.name=Test",
                        "-c",
                        "user.email=test@example.invalid",
                        "-c",
                        "commit.gpgsign=false",
                        "commit",
                        "--allow-empty",
                        "-m",
                        "Candidate",
                    )
                    sha = release.command("git", "rev-parse", "HEAD")
                    release.command(
                        "git", "push", "origin", "HEAD:refs/heads/releases/0.59.3-rc.2"
                    )
                    with (
                        patch.object(release, "ref_sha", return_value=None),
                        patch.dict(
                            os.environ,
                            {
                                "GPG_SECRET_KEY": identity.gpg(
                                    "--armor",
                                    "--export-secret-keys",
                                    identity.fingerprint,
                                ).decode(),
                                "SOURCE_SIGNING_FINGERPRINT": identity.fingerprint,
                            },
                        ),
                    ):
                        release.final_refs(release.Candidate("0.59.3-rc.2", sha))
                    for ref in ("refs/heads/releases/0.59.3", "v0.59.3^{commit}"):
                        self.assertEqual(
                            release.command(
                                "git", "--git-dir", str(remote), "rev-parse", ref
                            ),
                            sha,
                        )
                    release.command("git", "verify-tag", "v0.59.3")
                finally:
                    os.chdir(previous)

    def test_request_json_includes_http_error_body_and_preserves_status_code(self):
        error = urllib.error.HTTPError(
            "https://releases.apache.org/api/publisher/ssh/register",
            401,
            "",
            None,
            io.BytesIO(b'{"error":"GitHub OIDC event schedule is not accepted"}'),
        )
        with (
            patch.object(release.urllib.request, "urlopen", side_effect=error),
            self.assertRaises(urllib.error.HTTPError) as raised,
        ):
            release.request_json(
                "https://releases.apache.org/api/publisher/ssh/register",
                {"publisher": "github"},
            )
        self.assertEqual(raised.exception.code, 401)
        self.assertIn("GitHub OIDC event schedule is not accepted", str(raised.exception))

    def test_scheduled_sync_notifies_ready_for_manual_publish_when_vote_passes(self):
        approved_release = {
            "version": self.candidate.version,
            "phase": "release",
            "vote_resolved": "2026-12-08T00:00:00Z",
            "voted_revision_number": "00004",
            "current_vote_seq": 1,
        }
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "github_output"
            with (
                patch.dict(
                    os.environ,
                    {
                        "GITHUB_OUTPUT": str(output),
                        "GITHUB_EVENT_NAME": "schedule",
                    },
                ),
                patch.object(release, "candidates", return_value=[self.candidate.rc]),
                patch.object(
                    release.Candidate, "load", return_value=self.candidate
                ),
                patch.object(
                    release.Candidate, "atr", return_value=approved_release
                ),
                patch.object(release, "version_notes", return_value=""),
                patch.object(release, "discussion", return_value={"id": "discussion"}),
                patch.object(release, "comment_once") as comment,
            ):
                for phase in ("release_preview", "release"):
                    approved_release["phase"] = phase
                    release.sync()
                self.assertEqual(comment.call_count, 2)
                before, after = comment.call_args_list
                self.assertEqual(before.args[:2], after.args[:2])
                for call in (before, after):
                    self.assertIn(
                        "gh workflow run release_publish.yml --repo apache/opendal "
                        f"--ref main -f rc={self.candidate.rc}",
                        call.args[2],
                    )
                self.assertIn(
                    f"candidates={json.dumps([self.candidate.rc])}",
                    output.read_text(encoding="utf-8"),
                )


if __name__ == "__main__":
    unittest.main()
