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

local opendal = require("opendal")

describe("opendal unit test", function()
  describe("opendal.operator.from_uri", function()
    it("opens storage without an options table", function()
      local op = opendal.operator.from_uri("memory:///")
      op:write("hello.txt", "hello")
      assert.equal("hello", op:read("hello.txt"))
    end)

    it("overrides matching query keys and keeps the configured layer", function()
      local uri = "memory:///?layers=timeout&layer.timeout.timeout=invalid"
      local ok, err = pcall(opendal.operator.from_uri, uri, { root = "test" })
      assert.is_false(ok)
      assert.matches("ConfigInvalid", tostring(err))
      local op = opendal.operator.from_uri(uri, { ["LAYER.timeout.timeout"] = "5s" })
      assert.is_false(op:is_exist("missing.txt"))
    end)

    it("raises a configuration error for a malformed URI", function()
      local ok, err = pcall(opendal.operator.from_uri, "memory://[")
      assert.is_false(ok)
      assert.matches("ConfigInvalid", tostring(err))
      assert.matches("failed to parse uri", tostring(err))
    end)
  end)
  describe("opendal fs schema", function()
    it("operator function in fs schema", function()
      local op, err = opendal.operator.new("fs",{root="/tmp"})
      assert.is_nil(err)
      assert.is_nil(op:write("test.txt","hello world"))
      local res, err = op:read("test.txt")
      assert.is_nil(err)
      assert.are.equal(res, "hello world")
      assert.is_nil(op:delete("test_dir/"))
      assert.is_nil(op:delete("test_dir_1/"))
      assert.is_nil(op:create_dir("test_dir/"))
      assert.equal(op:is_exist("test_dir/"), true)
      assert.is_nil(op:rename("test.txt", "test_1.txt"))
      assert.equal(op:is_exist("test_1.txt"), true)
      assert.equal(op:is_exist("test.txt"), false)
      assert.equal(op:is_exist("test_1.txt"), true)
      assert.is_nil(op:delete("test_1.txt"))
      assert.equal(op:is_exist("test_1.txt"), false)
    end)
    it("meta function in fs schema", function()
      local op, err = opendal.operator.new("fs",{root="/tmp"})
      assert.is_nil(err)
      assert.is_nil(op:write("test.txt","hello world"))
      local meta, err = op:stat("test.txt")
      assert.is_nil(err)
      local res, err = meta:content_length()
      assert.is_nil(err)
      assert.are.equal(res, 11)
      local res, err = meta:is_file()
      assert.is_nil(err)
      assert.are.equal(res, true)
      local res, err = meta:is_dir()
      assert.is_nil(err)
      assert.are.equal(res, false)
    end)
  end)
  describe("opendal memory schema", function()
    it("operator function in memory schema", function()
      local op, err = opendal.operator.new("memory",{root="/tmp"})
      assert.is_nil(err)
      assert.is_nil(op:write("test.txt","hello world"))
      local res, err = op:read("test.txt")
      assert.is_nil(err)
      assert.are.equal(res, "hello world")
      assert.equal(op:is_exist("test.txt"), true)
      assert.is_nil(op:delete("test.txt"))
      assert.equal(op:is_exist("test.txt"), false)
    end)
    it("meta function in memory schema", function()
      local op, err = opendal.operator.new("memory",{root="/tmp"})
      assert.is_nil(err)
      assert.is_nil(op:write("test.txt","hello world"))
      local meta, err = op:stat("test.txt")
      assert.is_nil(err)
      local res, err = meta:content_length()
      assert.is_nil(err)
      assert.are.equal(res, 11)
      local res, err = meta:is_file()
      assert.is_nil(err)
      assert.are.equal(res, true)
      local res, err = meta:is_dir()
      assert.is_nil(err)
      assert.are.equal(res, false)
    end)
  end)
  describe("if_not_exists option", function()
    it("keeps an existing file on write", function()
      local op = opendal.operator.new("memory", {})
      op:write("new.txt", "first", { if_not_exists = true })
      local ok, err = pcall(op.write, op, "new.txt", "second", { if_not_exists = true })
      assert.is_false(ok)
      assert.matches("ConditionNotMatch", tostring(err))
      assert.equal("first", op:read("new.txt"))
      op:write("new.txt", "third", { if_not_exists = false })
      assert.equal("third", op:read("new.txt"))
    end)
    it("keeps both files on rename", function()
      local op = opendal.operator.new("memory", {})
      op:write("src.txt", "src")
      op:write("dst.txt", "dst")
      local ok, err = pcall(op.rename, op, "src.txt", "dst.txt", { if_not_exists = true })
      assert.is_false(ok)
      assert.matches("ConditionNotMatch", tostring(err))
      assert.equal("src", op:read("src.txt"))
      assert.equal("dst", op:read("dst.txt"))
      op:rename("src.txt", "free.txt", { if_not_exists = true })
      assert.equal("src", op:read("free.txt"))
      assert.is_false(op:is_exist("src.txt"))
    end)
    it("rejects unknown keys and non-boolean values without writing", function()
      local op = opendal.operator.new("memory", {})
      op:write("a.txt", "old")
      for message, options in pairs({
        ["unknown option: if_not_exist"] = { if_not_exist = true },
        ["if_not_exists must be a boolean"] = { if_not_exists = "true" },
      }) do
        local ok, err = pcall(op.write, op, "a.txt", "new", options)
        assert.is_false(ok)
        assert.matches(message, tostring(err))
        assert.equal("old", op:read("a.txt"))
      end
    end)
  end)
  describe("opendal binary payload", function()
    -- Lua strings are raw byte sequences, so write must accept bytes that are
    -- not valid UTF-8, including embedded NUL bytes.
    it("writes and reads binary bytes", function()
      local op, err = opendal.operator.new("memory",{root="/tmp"})
      assert.is_nil(err)

      local payload = "\0\255\128bin"
      assert.is_nil(op:write("binary.bin", payload))

      local data, read_err = op:read("binary.bin")
      assert.is_nil(read_err)
      assert.are.equal(#data, #payload)
      assert.are.equal(data, payload)
    end)
    it("writes bytes returned by read", function()
      local op, err = opendal.operator.new("memory",{root="/tmp"})
      assert.is_nil(err)

      local payload = "\0\255\128\0\1\2\253\254"
      assert.is_nil(op:write("source.bin", payload))

      local copied, read_err = op:read("source.bin")
      assert.is_nil(read_err)
      assert.is_nil(op:write("copy.bin", copied))

      local data, copy_err = op:read("copy.bin")
      assert.is_nil(copy_err)
      assert.are.equal(data, payload)
    end)
    it("writes utf-8 text unchanged", function()
      local op, err = opendal.operator.new("memory",{root="/tmp"})
      assert.is_nil(err)

      local text = "hello world, \228\189\160\229\165\189"
      assert.is_nil(op:write("text.txt", text))

      local data, read_err = op:read("text.txt")
      assert.is_nil(read_err)
      assert.are.equal(data, text)
    end)
  end)
end)
