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
    def test_nodejs_guards(self):
        source = '''
        // scheme, return and OPENDAL_TEST_SKIP are examples
        test.runIf(capability.write)('write', async () => {
          if (service_name || op.scheme() || process.env['OPENDAL_S3_PROVIDER']) return
          if (process.env.OPENDAL_TEST_MINIO_WITHOUT_CRC64NVME) { return; }
          await expect.poll(() => op.stat('https://example.com')).toBeDefined()
          while (pending) await setTimeout(100)
          new Operator('memory')
        })
        test('portable', () => { return checkLayer(op) })
        '''
        self.assertEqual(list(lint.nodejs_sites(source)), [("write", kind) for kind in (
            "service_name", "scheme", "OPENDAL_S3_PROVIDER", "return",
            "OPENDAL_TEST_MINIO_WITHOUT_CRC64NVME", "return", "poll", "setTimeout", "new Operator",
        )])

    def test_nodejs_condition_and_body_are_counted_once(self):
        source = '''
        test.skipIf(process.env.OPENDAL_TEST === 'memory')('get capability', () => {})
        test.runIf(
          capability.write && op.scheme() !== 'fs' && process.env['OPENDAL_S3_PROVIDER']
        )('write', () => { if (process.env.OPENDAL_TEST_SWITCH) return })
        describe.skipIf(service_name === 'gcs')('metadata', () => {})
        it.runIf(process.env.OPENDAL_TEST_FLAG)('stat', () => {})
        test.skipIf(!capability.read)('read a URL with a scheme', () => {})
        test.runIf(op.capability().list)('list', () => {})
        '''
        self.assertEqual(list(lint.nodejs_sites(source)), [
            ('get capability', 'OPENDAL_TEST'),
            ('write', 'scheme'),
            ('write', 'OPENDAL_S3_PROVIDER'),
            ('write', 'OPENDAL_TEST_SWITCH'),
            ('write', 'return'),
            ('metadata', 'service_name'),
            ('stat', 'OPENDAL_TEST_FLAG'),
        ])

    def test_nodejs_setup_selectors_and_template_titles(self):
        source = '''
        import { loadTestSchemeFromEnv, loadConfigFromEnv } from '../utils.mjs'
        test.skipIf(loadTestSchemeFromEnv() === 'memory')('read', () => {})
        test.runIf(process.env.OPENDAL_MEMORY_ROOT)(`URL with scheme`, () => {
          if (loadConfigFromEnv('fs').root || process.env['OPENDAL_FS_ROOT']) return
        })
        test('root', () => setupValue(key) || checkRandomRootEnabled())
        test.runIf(capability.read)(`URL with scheme`, () => read(path))
        test(`read ${process.env.OPENDAL_TEST}`, () => {})
        '''
        self.assertEqual([kind for _, kind in lint.nodejs_sites(source)], [
            'loadTestSchemeFromEnv', 'OPENDAL_MEMORY_ROOT', 'loadConfigFromEnv',
            'OPENDAL_FS_ROOT', 'return', 'setupValue', 'checkRandomRootEnabled', 'OPENDAL_TEST',
        ])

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

    def test_behavior_source_is_read_as_utf8_on_legacy_locales(self):
        read_text = Path.read_text

        def read_with_locale_default(path, encoding=None):
            return read_text(path, encoding=encoding or "cp1252")

        with TemporaryDirectory() as directory:
            suite = Path(directory)
            allowed = suite / "allowed.txt"
            allowed.write_text("", encoding="utf-8")
            cases = suite / "cases.rs"
            cases.write_text("// \u0410\nfn portable() {}\n", encoding="utf-8")
            with patch.object(Path, "read_text", read_with_locale_default):
                with patch.multiple(lint, SUITE=suite, ALLOWLIST=allowed):
                    self.assertEqual(list(lint.check_suite()), [])

    def test_c_guards(self):
        source = '''
static bool backend(const opendal_test_context* ctx) {
    return strcmp(ctx->config->scheme, "fs") == 0;
}
void test_case(opendal_test_context* ctx)
{
    if (is_b2(ctx) || opendal_operator_info_get_scheme(info)) return;
    if (getenv("OPENDAL_TEST_SWITCH")) std::this_thread::sleep_for(delay);
    if (setup_value("OPENDAL_S3_PROVIDER")) usleep(10);
}
void test_portable(opendal_test_context* ctx) {
    // sleep(1); return;
    OPENDAL_ASSERT(opendal_capability_has(&cap, OPENDAL_CAP_LIST), "list");
    OPENDAL_ASSERT(is_file(meta), "file");
}
'''
        self.assertCountEqual(
            lint.c_sites(source),
            [("backend", "scheme")] + [("test_case", kind) for kind in (
                "is_b2", "opendal_operator_info_get_scheme", "return", "getenv",
                "OPENDAL_TEST_SWITCH", "sleep_for", "setup_value", "OPENDAL_S3_PROVIDER", "usleep",
            )],
        )

    def test_dotnet_guards(self):
        source = '''
public async Task Shared()
{
    if (IsService("gcs") || Op.Info.Scheme == "fs" || IsMemory()) return;
    if (Environment.GetEnvironmentVariable("OPENDAL_S3_PROVIDER") != null)
        await Task.Delay(100);
    Thread.Sleep(10);
    while (!Op.Exists(path)) await Task.Yield();
    WaitForVisibility();
    var value = Op.Info.Name;
    BehaviorSetup.Value(key);
}
private Task Helper() { return Task.CompletedTask; }
public void Portable()
{
    // IsService("memory") and OPENDAL_TEST are forbidden.
    Require(c => c.Read && c.Write);
    Assert.SkipUnless(Op.Info.Hints.DirStat, "requires directory stat");
    Assert.Equal(ErrorCode.NotFound, error.Code);
}
'''
        self.assertEqual(list(lint.dotnet_sites(source)), [
            ("Shared", kind) for kind in (
                "IsService", '"gcs"', "Scheme", '"fs"', "IsMemory", "return;",
                "GetEnvironmentVariable", "OPENDAL_S3_PROVIDER", "Delay", "Sleep",
                "Task.Yield", "WaitForVisibility", "Info.Name", "BehaviorSetup.Value",
            )
        ] + [("Helper", "returnTask.CompletedTask;")])

    def test_python_guards(self):
        source = '''
# OPENDAL_TEST_COMMENT
async def test_case(service_name, operator):
    if service_name == "fs" or operator.info().scheme() == "memory":
        return
    if os.getenv("OPENDAL_TEST_SWITCH") or os.environ["OPENDAL_S3_PROVIDER"]:
        await asyncio.sleep(1)

def test_portable(operator):
    if not operator.capability().write:
        pytest.skip("requires write")
    assert operator.read("scheme") == b"data"
'''
        self.assertCountEqual(
            lint.python_sites(source),
            [("test_case", kind) for kind in (
                "service_name", "scheme", "return", "OPENDAL_TEST_SWITCH",
                "OPENDAL_S3_PROVIDER", "sleep",
            )],
        )

    def test_java_guards(self):
        source = '''
        // scheme() and OPENDAL_TEST in a comment
        void testList() {
            String path = "https://example.org/";
            if (op().info.scheme.equals(System.getenv("OPENDAL_S3_PROVIDER"))) return;
            /* Thread.sleep(1); */
            assumeTrue(op().info.capability.list);
        }
        void testStat() { Thread.sleep(1000); }
        '''
        self.assertEqual(list(lint.java_sites(source)), [
            ("testList", "scheme"), ("testList", "getenv"),
            ("testList", "OPENDAL_S3_PROVIDER"), ("testList", "return"),
            ("testStat", "sleep"),
        ])

    def test_go_guards(self):
        source = '''
func testPortable(t *testing.T) {
    // op.Info().GetScheme() == "s3"
    if !cap.Write() { t.Skip("requires Write") }
    assert.Equal("scheme", value)
}
func testCase() {
    if op.Info().GetScheme () == "gcs" || isS3(op) { return }
    switch scheme { case "b2": time.Sleep(delay) }
    if setupValue(`OPENDAL_TEST_SWITCH`) != "" { require.Eventually(t, condition) }
    os.LookupEnv("OPENDAL_S3_PROVIDER")
    waitForServiceName(op)
    skipIfGcs(t)
    time.NewTicker(delay)
    return // skipped
}
'''
        self.assertCountEqual(list(lint.go_sites(source)), [
            ("testCase", kind) for kind in (
                "GetScheme", "gcs", "isS3", "return", "scheme", "b2", "Sleep",
                "setupValue", "OPENDAL_TEST_SWITCH", "Eventually", "LookupEnv",
                "OPENDAL_S3_PROVIDER", "waitForServiceName", "skipIfGcs", "NewTicker", "return",
            )
        ])

    def test_cpp_guards(self):
        source = '''
        OPENDAL_TEST_F(ListBehaviorTest, Bad) {
            if (TestConfig::instance().service_name() == "cos" ||
                op.Info().Scheme() == FS_SCHEME || is_service("ftp") || IsCos()) return
                ;
            if (std::getenv("OPENDAL_TEST_SWITCH")) WaitForCosVisibility(dir);
            std::this_thread::sleep_for(250ms);
        }
        OPENDAL_TEST_F(ListBehaviorTest, Good) {
            // return; WaitForCosVisibility(dir);
            OPENDAL_SKIP_IF_UNSUPPORTED_LIST();
            if (!capability_.stat) GTEST_SKIP();
            EXPECT_EQ(op_.Read(path), "scheme");
        }'''
        self.assertCountEqual(
            lint.cpp_sites(source),
            [("ListBehaviorTest.Bad", kind) for kind in (
                "TestConfig", "service_name", "cos", "Scheme", "FS_SCHEME", "is_service", "ftp", "IsCos",
                "return;", "getenv", "OPENDAL_TEST_SWITCH", "WaitForCosVisibility", "sleep_for",
            )],
        )

    def test_ruby_guards(self):
        source = '''
# OPENDAL_TEST_COMMENT
test "read data" do
  return if @op.info.scheme == "fs" || SERVICE == "memory"
  next if service_is?("s3") || s3? || ENV.fetch("OPENDAL_S3_PROVIDER")
  sleep(1) until visible?
  wait_for_listing if uses_s3?
end

def service_is?(name)
  current_service == name
end

test "portable" do
  skip("Not supported") unless @op.capability.read
  assert_equal "scheme", @op.read("service")
end
'''
        self.assertCountEqual(
            lint.ruby_sites(source),
            [("test_read_data", kind) for kind in (
                "return", "scheme", "SERVICE", "next", "service_is?", "s3?",
                "ENV", "OPENDAL_S3_PROVIDER", "sleep", "wait_for_listing", "uses_s3?",
            )] + [("service_is?", "current_service")],
        )

    def test_ruby_environment_reads(self):
        source = '''
test "ENV controls" do
  skip "slow on CI" if ENV["CI"]
  skip if ENV.fetch("SKIP_FLAKY", "false") == "true"
end

test "portable" do
  # ENV.fetch("CI")
  skip("Not supported") unless @op.capability.read
  assert_equal 'ENV["CI"]', @op.read("ENV")
end
'''
        self.assertEqual(list(lint.ruby_sites(source)), [("test_ENV_controls", "ENV")] * 2)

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
        guard = 'if [ "${TEST_HARNESS:-rust}" = rust ]; then'
        self.assertEqual(list(lint.check_setup([guard, comment, skip, "fi"])), [])
        for lines in (
            [skip], [reason, skip], [f"# {issue}", skip], [comment, "", skip],
            [comment.replace("issues", "pull"), skip],
            [comment, skip.replace("test_one", "test_*")],
            [comment, skip.replace("behavior::test_two", "")],
            [comment, skip, skip],
        ):
            with self.subTest(lines=lines):
                self.assertTrue(list(lint.check_setup([guard, *lines, "fi"])))
        for lines in (
            [comment, skip], [guard, comment, skip],
            [guard.replace("= rust", "= pyhton"), comment, skip, "fi"],
            [guard.replace("= rust", "!= python"), comment, skip, "fi"],
        ):
            self.assertTrue(list(lint.check_setup(lines)))

    def test_setup_dispatch_requires_a_harness(self):
        setup = '    uses: ./.github/services/${{ inputs.service }}/${{ inputs.setup }}'
        for lines in ([setup], [setup, "    env:", "      TEST_HARNESS: rust"]):
            self.assertTrue(list(lint.check_dispatch(lines, "python")))
        self.assertEqual(list(lint.check_dispatch(
            [setup, "    env:", "      TEST_HARNESS: python"], "python"
        )), [])
