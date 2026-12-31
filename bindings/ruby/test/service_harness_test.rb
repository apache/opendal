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

# frozen_string_literal: true

require "test_helper"
require "open3"

class ServiceHarnessTest < ActiveSupport::TestCase
  CASE = "test_read_and_write_text"

  test "setup skips are visible and rerun with the native name filter" do
    output, status = run_service(CASE, "-n", CASE)
    assert status.success?, output
    assert_includes output, "OPENDAL_TEST_SKIP: #{CASE}"
    assert_match(/1 tests?, 0 assertions?, 0 failures, 0 errors, 1 skips?/, output)

    output, status = run_service("behavior::#{CASE},test_stat_empty_path", "--ignored", "-n", "Service::BlockingOperatorTest##{CASE}")
    assert status.success?, output
    assert_match(/1 tests?, 1 assertions?, 0 failures, 0 errors, 0 skips/, output)
  end

  test "reset clears the skip and service configuration" do
    probe = <<~RUBY
      class RootTest < Service::TestCase
        def test_default_root
          assert_equal "/", @op.info.root
        end
      end
    RUBY
    output, status = run_service("__OPENDAL_TEST_UNSET__", "-n", "test_default_root", extra: probe)
    assert status.success?, output
    assert_match(/1 tests?, 1 assertions?, 0 failures, 0 errors, 0 skips/, output)
  end

  test "invalid setup skips fail before filtering" do
    {
      "" => "Empty",
      "#{CASE}," => "Invalid",
      "test_*" => "Invalid",
      "test_unknown" => "Unknown",
      "#{CASE},behavior::#{CASE}" => "Duplicate"
    }.each do |value, reason|
      output, status = run_service(value, "-n", "test_stat_empty_path")
      refute status.success?, output
      assert_includes output, "#{reason} OPENDAL_TEST_SKIP"
    end
  end

  test "class filters cannot hide ambiguous service names" do
    output, status = run_service(CASE, "-n", "/Service::BlockingOperatorTest/", extra: "class OtherTest < Service::BlockingOperatorTest; end")
    refute status.success?, output
    assert_includes output, "Ambiguous OPENDAL_TEST_SKIP: #{CASE}"
  end

  private

  def run_service(value, *args, extra: "")
    env = {
      "OPENDAL_TEST" => "memory", "OPENDAL_TEST_SKIP" => value,
      "OPENDAL_MEMORY_ROOT" => "__OPENDAL_TEST_UNSET__", "OPENDAL_DISABLE_RANDOM_ROOT" => "true",
      "PARALLEL_WORKERS" => "1"
    }
    Open3.capture2e(env, RbConfig.ruby, "-Itest", "-Ilib", "-rservice/blocking_operator_test", "-e", extra, "--", *args,
      chdir: File.expand_path("..", __dir__))
  end
end
