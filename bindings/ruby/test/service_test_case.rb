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
require "securerandom"

module Service
  class TestCase < ActiveSupport::TestCase
    UNSET = "__OPENDAL_TEST_UNSET__"

    class << self
      attr_reader :skips

      def minitest_plugin_options(parser, options)
        parser.on("--ignored", "Run only OPENDAL_TEST_SKIP cases") { options[:ignored] = true }
      end

      def minitest_plugin_init(options)
        @skips = []
        value = ENV["OPENDAL_TEST_SKIP"]
        suites = Minitest::Runnable.runnables.select { |suite| suite < TestCase }
        if value && value != UNSET
          # Validate against all loaded service tests before Minitest filters them.
          cases = suites.flat_map(&:runnable_methods).tally
          names = value.split(",", -1).map { |entry| entry.strip.delete_prefix("behavior::") }
          abort "Empty OPENDAL_TEST_SKIP" if names.empty?
          names.each do |name|
            abort "Invalid OPENDAL_TEST_SKIP: #{name.inspect}" unless /\Atest_\w+\z/.match?(name)
            abort "Duplicate OPENDAL_TEST_SKIP: #{name}" if @skips.include?(name)
            abort "Unknown OPENDAL_TEST_SKIP: #{name}" unless cases.key?(name)
            abort "Ambiguous OPENDAL_TEST_SKIP: #{name}" if cases[name] > 1
            @skips << name
          end
        end

        if options[:ignored]
          selected = suites.flat_map do |suite|
            (suite.filter_runnable_methods(options) & @skips).map { |name| "#{suite}##{name}" }
          end
          options[:include] = /\A#{Regexp.union(selected)}\z/
          @skips = []
        end
      end
    end

    setup do
      skip("OPENDAL_TEST_SKIP: #{name}") if TestCase.skips.include?(name)
      service = ENV["OPENDAL_TEST"]
      skip("OPENDAL_TEST not set") if !service || service == UNSET

      prefix = "OPENDAL_#{service.upcase.tr("-", "_")}_"
      config = {}
      ENV.each do |key, value|
        if key.start_with?(prefix) && value != UNSET
          config[key.delete_prefix(prefix).downcase] = value
        end
      end
      unless ENV["OPENDAL_DISABLE_RANDOM_ROOT"] == "true"
        config["root"] = "#{config.fetch("root", "/")}/#{SecureRandom.uuid}/"
      end
      @op = OpenDal::Operator.new(service, config)
    end
  end
end

Minitest.register_plugin(Service::TestCase)
