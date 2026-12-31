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

require "active_support/core_ext/numeric/time"
require "test_helper"
require "uri"

class PresignTest < ActiveSupport::TestCase
  DISPOSITION = 'attachment; filename="report 2026.csv"'

  setup do
    # Static test credentials let S3 sign locally without contacting a storage service.
    @op = OpenDal::Operator.new("s3", {
      "bucket" => "opendal-test",
      "region" => "us-east-1",
      "endpoint" => "https://s3.us-east-1.amazonaws.com",
      "access_key_id" => "opendal-test-access-key",
      "secret_access_key" => "opendal-test-secret-key",
      "disable_config_load" => "true"
    })
  end

  test "presign_read, presign_write, presign_stat, and presign_delete return signed requests" do
    read_req = @op.presign_read("report.csv", 600)
    write_req = @op.presign_write("report.csv", 600)
    stat_req = @op.presign_stat("report.csv", 600)
    delete_req = @op.presign_delete("report.csv", 600)

    assert_kind_of OpenDal::PresignedRequest, read_req
    assert_kind_of OpenDal::PresignedRequest, write_req
    assert_kind_of OpenDal::PresignedRequest, stat_req
    assert_kind_of OpenDal::PresignedRequest, delete_req

    assert_equal "GET", read_req.http_method
    assert_equal "PUT", write_req.http_method
    assert_equal "HEAD", stat_req.http_method
    assert_equal "DELETE", delete_req.http_method
    assert read_req.method(:uri).call == read_req.uri,
      "expected Object#method(:uri) to return the signed URI"

    [read_req, write_req, stat_req, delete_req].each do |req|
      params = query_params(req.uri)
      assert params.key?("X-Amz-Signature"), "expected X-Amz-Signature query parameter"
      assert_equal "600", params["X-Amz-Expires"]
      assert_kind_of Hash, req.headers
      assert_not req.headers.key?("range")
    end
  end

  test "headers returns a fresh copy on each call" do
    req = @op.presign_read("report.csv", 600)
    headers = req.headers
    headers["x-custom"] = "mutated"

    assert_not req.headers.key?("x-custom")
  end

  test "PresignedRequest#inspect retains HTTP method and omits credentials and headers" do
    req = @op.presign_write("report.csv", 600, user_metadata: {"secret" => "top-secret"})
    inspected = req.inspect

    assert_includes inspected, "PUT"
    assert !inspected.include?(req.uri), "expected inspect output to omit the signed URI"
    assert_not_includes inspected, "opendal-test-access-key"
    assert_not_includes inspected, "X-Amz-Signature"
    assert_not_includes inspected, "top-secret"
  end

  test "PresignedRequest.new cannot be called directly" do
    assert_raises(TypeError) { OpenDal::PresignedRequest.new }
  end

  test "presign_read supports range, version, conditions, and response overrides" do
    modified_since = Time.utc(2024, 1, 2, 3, 4, 5)
    unmodified_since = Time.utc(2025, 6, 7, 8, 9, 10)

    req = @op.presign_read(
      "report.csv",
      600,
      offset: 2,
      size: 4,
      version: "version-1",
      if_match: '"etag"',
      if_none_match: '"other"',
      if_modified_since: modified_since,
      if_unmodified_since: unmodified_since,
      override_content_type: "text/csv",
      override_cache_control: "private, max-age=60",
      override_content_disposition: DISPOSITION
    )

    assert_equal "GET", req.http_method
    assert_equal "bytes=2-5", req.headers["range"]
    assert_equal '"etag"', req.headers["if-match"]
    assert_equal '"other"', req.headers["if-none-match"]
    assert_equal "Tue, 02 Jan 2024 03:04:05 GMT", req.headers["if-modified-since"]
    assert_equal "Sat, 07 Jun 2025 08:09:10 GMT", req.headers["if-unmodified-since"]

    params = query_params(req.uri)
    assert_equal "version-1", params["versionId"]
    assert_equal "text/csv", params["response-content-type"]
    assert_equal "private, max-age=60", params["response-cache-control"]
    assert_equal DISPOSITION, params["response-content-disposition"]
    assert_equal "600", params["X-Amz-Expires"]
  end

  test "presign_read supports open-ended and prefix byte ranges" do
    from_offset = @op.presign_read("report.csv", 600, offset: 10)
    assert_equal "bytes=10-", from_offset.headers["range"]

    from_start = @op.presign_read("report.csv", 600, size: 4)
    assert_equal "bytes=0-3", from_start.headers["range"]

    zero_offset = @op.presign_read("report.csv", 600, offset: 0)
    assert_not zero_offset.headers.key?("range")
  end

  test "presign_read accepts nil keyword arguments" do
    req = @op.presign_read(
      "report.csv",
      600,
      offset: nil,
      size: nil,
      version: nil,
      if_match: nil,
      if_none_match: nil,
      if_version_match: nil,
      if_version_not_match: nil,
      if_modified_since: nil,
      if_unmodified_since: nil,
      override_content_type: nil,
      override_cache_control: nil,
      override_content_disposition: nil
    )

    assert_equal "GET", req.http_method
    assert_not req.headers.key?("range")
  end

  test "presign_stat supports version, conditions, and response overrides" do
    modified_since = Time.utc(2024, 1, 2, 3, 4, 5)

    req = @op.presign_stat(
      "report.csv",
      600,
      version: "version-1",
      if_match: '"etag"',
      if_modified_since: modified_since,
      override_content_type: "text/csv",
      override_cache_control: "private, max-age=60",
      override_content_disposition: DISPOSITION
    )

    assert_equal "HEAD", req.http_method
    assert_equal '"etag"', req.headers["if-match"]
    assert_equal "Tue, 02 Jan 2024 03:04:05 GMT", req.headers["if-modified-since"]

    params = query_params(req.uri)
    assert_equal "version-1", params["versionId"]
    assert_equal "text/csv", params["response-content-type"]
    assert_equal "private, max-age=60", params["response-cache-control"]
    assert_equal DISPOSITION, params["response-content-disposition"]
  end

  test "presign_write supports metadata headers and conditions" do
    req = @op.presign_write(
      "report.csv",
      600,
      content_type: "text/csv",
      content_disposition: DISPOSITION,
      content_encoding: "gzip",
      content_language: "en-US",
      cache_control: "private, max-age=60",
      user_metadata: {"source" => "ruby"},
      if_not_exists: true,
      if_match: '"etag"'
    )

    assert_equal "PUT", req.http_method
    assert_equal "text/csv", req.headers["content-type"]
    assert_equal DISPOSITION, req.headers["content-disposition"]
    assert_equal "gzip", req.headers["content-encoding"]
    assert_equal "en-US", req.headers["content-language"]
    assert_equal "private, max-age=60", req.headers["cache-control"]
    assert_equal "ruby", req.headers["x-amz-meta-source"]
    assert_equal "*", req.headers["if-none-match"]
    assert_equal '"etag"', req.headers["if-match"]
  end

  test "presign_write rejects requests with duplicate signed headers before returning" do
    err = assert_raises(RuntimeError) do
      @op.presign_write("f", 60, user_metadata: {"A" => "first", "a" => "second"})
    end

    assert_match(/duplicate header/i, err.message)
    assert_not_includes err.message, "first"
    assert_not_includes err.message, "second"
  end

  test "presign_delete supports version" do
    req = @op.presign_delete("report.csv", 600, version: "version-1")

    assert_equal "DELETE", req.http_method
    assert_equal "version-1", query_params(req.uri)["versionId"]
  end

  test "presign accepts integer, float, and ActiveSupport::Duration lifetimes" do
    min_req = @op.presign_read("report.csv", 1)
    assert_equal "1", query_params(min_req.uri)["X-Amz-Expires"]

    max_req = @op.presign_stat("report.csv", 604_800)
    assert_equal "604800", query_params(max_req.uri)["X-Amz-Expires"]

    float_req = @op.presign_write("report.csv", 600.0)
    assert_equal "600", query_params(float_req.uri)["X-Amz-Expires"]

    duration_req = @op.presign_delete("report.csv", 10.minutes)
    assert_equal "600", query_params(duration_req.uri)["X-Amz-Expires"]
  end

  test "presign validates expire durations" do
    [-1, -0.5, Float::NAN, Float::INFINITY, 1 << 100].each do |invalid|
      assert_raises(ArgumentError) { @op.presign_read("report.csv", invalid) }
      assert_raises(ArgumentError) { @op.presign_write("report.csv", invalid) }
      assert_raises(ArgumentError) { @op.presign_stat("report.csv", invalid) }
      assert_raises(ArgumentError) { @op.presign_delete("report.csv", invalid) }
    end

    ["600", nil, true].each do |wrong_type|
      assert_raises(TypeError) { @op.presign_read("report.csv", wrong_type) }
    end

    err = assert_raises(RuntimeError) { @op.presign_read("report.csv", 0) }
    assert_match(/lifetime/i, err.message)
  end

  test "presign rejects invalid arguments and option types" do
    assert_raises(ArgumentError) { @op.presign_read("report.csv") }
    assert_raises(ArgumentError) { @op.presign_read("report.csv", 600, "extra") }
    assert_raises(ArgumentError) { @op.presign_read("report.csv", 600, unknown: true) }
    assert_raises(ArgumentError) { @op.presign_read("report.csv", 600, unknown: nil) }
    assert_raises(ArgumentError) { @op.presign_write("report.csv", 600, unknown: nil) }
    assert_raises(ArgumentError) { @op.presign_stat("report.csv", 600, unknown: nil) }
    assert_raises(ArgumentError) { @op.presign_delete("report.csv", 600, unknown: nil) }

    assert_raises(TypeError) { @op.presign_read("report.csv", 600, offset: -0.5) }
    assert_raises(TypeError) { @op.presign_read("report.csv", 600, offset: 1.5) }
    assert_raises(TypeError) { @op.presign_read("report.csv", 600, size: 2.9) }
    assert_raises(TypeError) { @op.presign_read("report.csv", 600, offset: "2") }

    assert_raises(ArgumentError) { @op.presign_read("report.csv", 600, offset: -1) }
    assert_raises(ArgumentError) { @op.presign_read("report.csv", 600, offset: 1 << 100) }
    assert_raises(ArgumentError) { @op.presign_read("report.csv", 600, size: 0) }
    assert_raises(ArgumentError) { @op.presign_read("report.csv", 600, offset: (1 << 64) - 1, size: 2) }

    assert_raises(TypeError) { @op.presign_read("report.csv", 600, if_modified_since: "2024-01-01") }
    assert_raises(ArgumentError) { @op.presign_read("report.csv", 600, if_modified_since: Time.utc(12_000)) }
    assert_raises(ArgumentError) { @op.presign_stat("report.csv", 600, if_unmodified_since: Time.utc(12_000)) }
    assert_raises(TypeError) { @op.presign_write("report.csv", 600, if_not_exists: "false") }
    assert_raises(TypeError) { @op.presign_write("report.csv", 600, user_metadata: "invalid") }
  end

  test "presign raises Unsupported on services without presign capability" do
    op = OpenDal::Operator.new("memory", {})
    assert_not op.capability.presign

    %i[presign_read presign_write presign_stat presign_delete].each do |method_name|
      err = assert_raises(RuntimeError) { op.public_send(method_name, "file", 600) }
      assert_match(/Unsupported/, err.message)
    end
  end

  private

  def query_params(uri)
    URI.decode_www_form(URI.parse(uri).query).to_h
  end
end
