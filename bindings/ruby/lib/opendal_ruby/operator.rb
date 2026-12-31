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

module OpenDal
  class Operator
    # Creates an operator from a storage URI.
    #
    # Use only trusted URIs and options. Options override query parameters
    # with matching keys, ignoring ASCII case. Other query parameters still
    # apply and can configure the service, runtime context, and layers.
    #
    # @example
    #   OpenDal::Operator.from_uri("s3://example-bucket/data?region=us-east-1")
    # @param uri [String] Storage URI.
    # @param options [Hash{String => String}] Additional operator configuration.
    # @return [Operator]
    # @raise [RuntimeError] if OpenDAL cannot parse the URI or build the operator.
    def self.from_uri(uri, options = {})
      new(uri, options)
    end

    # Applies a middleware to the operator.
    # @param middleware [Middleware]
    # @return [Operator]
    def middleware(middleware)
      middleware.apply_to(self) # duck typing, expects a middleware to implement `#apply_to`
    end
  end
end
