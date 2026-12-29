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

class MiddlewaresTest < ActiveSupport::TestCase
  test "require raises when a middleware class cannot be defined" do
    lib = File.expand_path("../lib", __dir__)
    output, status = Open3.capture2e(RbConfig.ruby, "-I", lib, "-e", <<~RUBY)
      module OpenDal
        module Middleware
          Retry = 42
        end
      end
      begin
        require "opendal"
      rescue TypeError => error
        puts error.message
      end
    RUBY

    assert status.success?, output
    assert_includes output, "Retry"
  end

  test "builds a retry middleware" do
    assert_nothing_raised do
      OpenDal::Middleware::Retry.new
    end
  end

  test "builds a concurrent limit middleware" do
    assert_nothing_raised do
      OpenDal::Middleware::ConcurrentLimit.new(10)
    end
  end

  test "concurrent limit middleware rejects zero permits" do
    assert_raise(ArgumentError) do
      OpenDal::Middleware::ConcurrentLimit.new(0)
    end
  end

  test "builds a throttle middleware" do
    assert_nothing_raised do
      OpenDal::Middleware::Throttle.new(100, 10)
    end
  end

  test "throttle middleware rejects zero bandwidth or burst" do
    assert_raise(ArgumentError) do
      OpenDal::Middleware::Throttle.new(0, 10)
    end
    assert_raise(ArgumentError) do
      OpenDal::Middleware::Throttle.new(10, 0)
    end
  end

  test "builds a timeout middleware" do
    assert_nothing_raised do
      OpenDal::Middleware::Timeout.new(1.23, 1.0)
    end
  end

  test "checksum requirements apply independently on services without checksums" do
    op = OpenDal::Operator.new("memory", {})
    best_effort = op.middleware(OpenDal::Middleware::Checksum.new)
    best_effort.write("file", "data")
    assert_equal "data", best_effort.read("file")

    reader = op.middleware(OpenDal::Middleware::Checksum.new(require_read: true))
    reader.write("file", "updated")
    error = assert_raises(RuntimeError) { reader.read("file") }
    assert_match(/Unsupported/, error.message)

    writer = op.middleware(OpenDal::Middleware::Checksum.new(require_write: true))
    error = assert_raises(RuntimeError) { writer.write("file", "replacement") }
    assert_match(/Unsupported/, error.message)
    assert_equal "updated", writer.read("file")
  end

  test "checksum rejects non-boolean and unknown options" do
    assert_raises(TypeError) { OpenDal::Middleware::Checksum.new(require_read: "false") }
    assert_raises(TypeError) { OpenDal::Middleware::Checksum.new(require_write: nil) }
    assert_raises(ArgumentError) { OpenDal::Middleware::Checksum.new(required: true) }
  end

  test "hedge accepts fractional seconds and rejects invalid delays" do
    op = OpenDal::Operator.new("memory", {})
    op.write("file", "data")
    hedged = op.middleware(OpenDal::Middleware::Hedge.new(0.25))
    assert_equal 4, hedged.stat("file").content_length
    assert_equal "data", hedged.read("file")

    assert_raises(ArgumentError) { OpenDal::Middleware::Hedge.new(-1) }
    assert_raises(ArgumentError) { OpenDal::Middleware::Hedge.new(Float::NAN) }
  end

  test "immutable index snapshots paths and replaces only listings" do
    paths = ["dir/b", "dir/a", "dir/b", "file"]
    index = OpenDal::Middleware::ImmutableIndex.new(paths)
    paths.clear
    op = OpenDal::Operator.new("memory", {})
    indexed = op.middleware(index).middleware(OpenDal::Middleware::SanityCheck.new)
    indexed.write("other", "data")

    assert_equal ["dir/", "file"], indexed.list("/").map(&:path)
    assert_equal ["dir/b", "file"], indexed.list("/", recursive: true, start_after: "dir/a").map(&:path)
    assert_equal ["other"], op.list("/").map(&:path)
    assert_equal "data", indexed.read("other")
    assert_not indexed.exist?("file")
  end

  test "mime guess supplies content types on write and stat" do
    op = OpenDal::Operator.new("memory", {})
    typed = op.middleware(OpenDal::Middleware::MimeGuess.new)
    typed.write("data.json", "{}")
    assert_equal "application/json", op.stat("data.json").content_type

    op.write("readme.txt", "hello")
    assert_nil op.stat("readme.txt").content_type
    assert_equal "text/plain", typed.stat("readme.txt").content_type
  end

  test "route selects the first matching operator and falls back for unmatched paths" do
    base = OpenDal::Operator.new("memory", {})
    archive = OpenDal::Operator.new("memory", {})
    photos = OpenDal::Operator.new("memory", {})
    routes = OpenDal::Middleware::Route.new("archive/photos/**" => photos, "archive/**" => archive)
    op = base.middleware(routes)

    op.write("archive/photos/a.jpg", "photo")
    op.write("archive/b", "backup")
    op.write("c", "current")

    assert_equal "photo", photos.read("archive/photos/a.jpg")
    assert_not archive.exist?("archive/photos/a.jpg")
    assert_equal "backup", archive.read("archive/b")
    assert_equal "current", base.read("c")
    assert_equal ["c"], op.list("/", recursive: true).map(&:path)
  end

  test "route rejects invalid patterns and targets at construction" do
    op = OpenDal::Operator.new("memory", {})
    assert_raises(ArgumentError) { OpenDal::Middleware::Route.new("[" => op) }
    assert_raises(TypeError) { OpenDal::Middleware::Route.new("**" => "memory") }
  end
end
