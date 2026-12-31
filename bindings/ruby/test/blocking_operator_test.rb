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
require "tmpdir"

class BlockingOperatorTest < ActiveSupport::TestCase
  setup do
    @root = Dir.mktmpdir
    File.write("#{@root}/sample", "Sample data for testing")
    @op = OpenDal::Operator.new("fs", {"root" => @root})
  end

  teardown do
    FileUtils.remove_entry(@root) if File.exist?(@root)
  end

  test "from_uri uses the bucket and root from an S3 URI" do
    op = OpenDal::Operator.from_uri("s3://example-bucket/data?region=us-east-1&disable_config_load=true")

    assert_equal "example-bucket", op.info.name
    assert_equal "/data/", op.info.root
  end

  test "from_uri lets explicit options override query keys" do
    op = OpenDal::Operator.from_uri("memory:///?root=query", "ROOT" => "extra")

    assert_equal "/extra/", op.info.root
    op.write("file", "hello")
    assert_equal "hello", op.read("file")
  end

  test "from_uri reports invalid URIs" do
    error = assert_raises(RuntimeError) { OpenDal::Operator.from_uri("memory://[") }
    assert_match(/ConfigInvalid/, error.message)
  end

  test "write writes to a file" do
    @op.write("/file", "OpenDAL Ruby is ready.")

    assert_equal "OpenDAL Ruby is ready.", File.read("/#{@root}/file")
  end

  test "write writes binary" do
    # writes 32-bit signed integers
    @op.write("/file", [67305985, -50462977].pack("l*"))

    assert_equal [67305985, -50462977], File.binread("/#{@root}/file").unpack("l*")
  end

  test "read reads file data" do
    data = @op.read("/sample")

    assert_equal "Sample data for testing", data
  end

  test "stat returns file metadata" do
    stat = @op.stat("sample")

    assert stat.is_a?(OpenDal::Metadata)
    assert_equal 23, stat.content_length
    assert stat.file?
  end

  test "create_dir creates directory" do
    @op.create_dir("/new/directory/")
    assert File.directory?("#{@root}/new/directory/")
  end

  test "exists returns existence" do
    assert @op.exist?("sample")
  end

  test "delete removes file" do
    @op.delete("/sample")

    assert_not File.exist?("#{@root}/sample")
  end

  test "rename renames file" do
    @op.rename("/sample", "/new_name")

    assert_not File.exist?("#{@root}/sample")
    assert File.exist?("#{@root}/new_name")
  end

  test "delete only removes descendants when recursive is true" do
    op = OpenDal::Operator.new("memory", {})
    op.write("dir/child", "content")
    op.write("dir2/child", "keep")

    assert_raises(RuntimeError) { op.delete("dir/") }
    assert_equal "content", op.read("dir/child")
    assert_raises(RuntimeError) { op.delete("dir/", recursive: false) }
    assert_equal "content", op.read("dir/child")

    op.delete("dir/", recursive: true)
    assert_not op.exist?("dir/child")
    assert_equal "keep", op.read("dir2/child")
  end

  test "delete rejects invalid arguments before deleting" do
    assert_raises(ArgumentError) { @op.delete("sample", true) }
    assert_raises(ArgumentError) { @op.delete("sample", unknown: true) }
    assert_raises(TypeError) { @op.delete("sample", recursive: "false") }
    assert @op.exist?("sample")
  end

  test "recursive delete removes files" do
    @op.create_dir("/nested/directory/")
    @op.write("/nested/directory/text", "content")

    @op.delete("/", recursive: true)

    assert_empty Dir.children(@root)
  end

  test "copy copies file" do
    @op.copy("/sample", "/new_name")

    assert File.exist?("#{@root}/sample")
    assert File.exist?("#{@root}/new_name")
  end

  test "opens an IO" do
    io = @op.open("/sample", "rb")

    assert_not io.closed?

    io.close
  end

  test "open with block yields IO, closes on exit, and returns block value" do
    captured = nil
    result = @op.open("/sample", "r") do |io|
      captured = io
      assert_not io.closed?
      io.read(6)
    end
    assert_equal "Sample", result
    assert captured.closed?

    @op.open("/block_written", "w") do |io|
      io.write("committed")
    end
    assert_equal "committed", @op.read("/block_written")

    errored_io = nil
    assert_raises(RuntimeError) do
      @op.open("/sample", "r") do |io|
        errored_io = io
        raise "boom"
      end
    end
    assert errored_io.closed?

    broken_io = nil
    break_val = @op.open("/block_break", "w") do |io|
      broken_io = io
      io.write("before break")
      break :early
    end
    assert_equal :early, break_val
    assert broken_io.closed?
    assert_equal "before break", @op.read("/block_break")

    # `break` must still surface close errors (for example exclusive-create conflicts).
    mem = OpenDal::Operator.new("memory", {})
    mem.write("x", "old")
    err = assert_raises(RuntimeError) do
      mem.open("x", "wx") do |io|
        io.write("new")
        break :early
      end
    end
    assert_match(/ConditionNotMatch/, err.message)
    assert_equal "old", mem.read("x")

    # Block exceptions drop uncommitted writes instead of committing partial data.
    exc = assert_raises(RuntimeError) do
      mem.open("x", "w") do |io|
        io.write("prefix")
        raise "boom"
      end
    end
    assert_equal "boom", exc.message
    assert_equal "old", mem.read("x")
  end

  test "built-in middleware can be reused without replacing the original operator" do
    middlewares = [
      OpenDal::Middleware::Retry.new,
      OpenDal::Middleware::ConcurrentLimit.new(1),
      OpenDal::Middleware::Throttle.new(1024, 1024),
      OpenDal::Middleware::Timeout.new(10, 10)
    ]

    other = OpenDal::Operator.new("memory", {})
    other.write("sample", "in memory")

    middlewares.each do |middleware|
      layered = @op.middleware(middleware)
      assert_kind_of OpenDal::Operator, layered
      assert_not_same @op, layered
      assert_equal "Sample data for testing", layered.read("sample")

      reused = other.middleware(middleware)
      assert_not_same other, reused
      assert_equal "in memory", reused.read("sample")
    end
  end
end
