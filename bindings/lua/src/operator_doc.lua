--[[
    Licensed to the Apache Software Foundation (ASF) under one
    or more contributor license agreements.  See the NOTICE file
    distributed with this work for additional information
    regarding copyright ownership.  The ASF licenses this file
    to you under the Apache License, Version 2.0 (the
    "License"); you may not use this file except in compliance
    with the License.  You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

    Unless required by applicable law or agreed to in writing,
    software distributed under the License is distributed on an
    "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
    KIND, either express or implied.  See the License for the
    specific language governing permissions and limitations
    under the License.
]]

--- OpenDAL operator.
-- Operations block until completion and raise Lua errors on failure.
-- Use pcall to catch errors, including those raised by either constructor.
-- @classmod opendal.operator
-- @pragma nostrip

local _M = {}

--- Create an operator for a storage service.
-- @tparam string scheme Service scheme, such as "fs" or "s3".
-- @tparam table options Service configuration as key-value pairs.
-- See https://opendal.apache.org/services/ for supported options.
-- @treturn table The operator.
-- @static
-- @function new

--- Create an operator from a trusted storage URI.
-- @tparam string uri Storage URI, such as "s3://my-bucket/prefix/".
-- @tparam[opt] table options Trusted string options that override matching
-- query keys. Other query options still apply.
-- @treturn table The operator.
-- @static
-- @function from_uri

--- Write raw bytes to a file.
-- @tparam string path File path to write to.
-- @tparam string bytes Data to write.
-- @tparam[opt] table options Set `if_not_exists = true` to raise an error
-- instead of replacing an existing file. Services without support for
-- the condition raise an `Unsupported` error.
-- @function write

--- Read raw bytes from a file.
-- @tparam string path File path to read from.
-- @treturn string The file contents.
-- @function read

--- Delete an object.
-- @tparam string path Path to delete.
-- @function delete

--- Rename an object.
-- @tparam string src Source path.
-- @tparam string dst Destination path.
-- @tparam[opt] table options Set `if_not_exists = true` to raise an error
-- instead of replacing an existing destination. Services without support for
-- the condition raise an `Unsupported` error.
-- @function rename

--- Create a directory.
-- @tparam string path Directory path with an optional trailing slash.
-- @function create_dir

--- Check whether a path exists.
-- @tparam string path Path to check.
-- @treturn boolean True if the path exists, false otherwise.
-- @function is_exist

--- Get metadata for a path.
-- @tparam string path Path to inspect.
-- @treturn table An opendal.metadata instance.
-- @function stat

return _M
