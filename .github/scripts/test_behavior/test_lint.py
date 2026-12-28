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
from tempfile import TemporaryDirectory
from unittest.mock import patch

import lint


class BehaviorLintTest(unittest.TestCase):
    def test_allowlist_tracks_each_occurrence_in_its_function(self):
        with TemporaryDirectory() as directory:
            suite = Path(directory)
            allowed = suite / "allowed.txt"
            allowed.write_text("cases.rs:existing scheme()\n")
            cases = suite / "cases.rs"
            with patch.multiple(lint, SUITE=suite, ALLOWLIST=allowed):
                cases.write_text("fn existing() { op.scheme(); } // scheme()\n")
                self.assertEqual(list(lint.check_suite()), [])
                cases.write_text("fn existing() { op.scheme(); op.scheme(); }")
                self.assertEqual(len(list(lint.check_suite())), 1)
                cases.write_text("fn other() { op.scheme(); }")
                errors = list(lint.check_suite())
                self.assertTrue(any("other" in error for error in errors))
                self.assertTrue(any("stale" in error for error in errors))

    def test_multiline_guards(self):
        source = '''
        fn case() {
            if op.info().scheme () == services::FS_SCHEME
                && std::env::var("OPENDAL_TEST_FS").is_ok() {
                return
                    Ok(());
            }
            Ok(())
        }'''
        self.assertEqual(
            [kind for _, kind in lint.sites(source)],
            ["scheme()", "FS_SCHEME", "OPENDAL_TEST_FS", "return Ok(())"],
        )

    def test_setup_skip_requires_adjacent_explanation_and_issue(self):
        issue = "https://github.com/apache/opendal/issues/7502"
        reason = "# Listings can lag behind deletes"
        comment = f"{reason} {issue}"
        skip = 'echo "OPENDAL_TEST_SKIP=test_one,behavior::test_two" >> "$GITHUB_ENV"'
        self.assertEqual(list(lint.check_setup([comment, skip])), [])
        for lines in (
            [skip], [reason, skip], [f"# {issue}", skip], [comment, "", skip],
            [comment.replace("issues", "pull"), skip],
            [comment, "OPENDAL_TEST_SKIP=test_*"],
            [comment, "OPENDAL_TEST_SKIP=test_one,"],
            [comment, skip, skip],
        ):
            with self.subTest(lines=lines):
                self.assertTrue(list(lint.check_setup(lines)))
