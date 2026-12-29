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

require "rbconfig"

# We support two packaging formats: conventional gems and skinny gems.
# This custom loader loads the corresponding binary for the running Ruby.
ruby_abi = RUBY_VERSION.split(".").first(2).join(".")
precompiled_extension = "opendal_ruby/#{ruby_abi}/opendal_ruby"
if File.file?(File.join(__dir__, "#{precompiled_extension}.#{RbConfig::CONFIG.fetch("DLEXT")}"))
  require_relative precompiled_extension
else
  # Source gem installations and local builds use an unversioned extension.
  require_relative "opendal_ruby"
end
require_relative "opendal_ruby/io"
require_relative "opendal_ruby/entry"
require_relative "opendal_ruby/metadata"
require_relative "opendal_ruby/operator"
require_relative "opendal_ruby/operator_info"
require_relative "opendal_ruby/presigned_request"
