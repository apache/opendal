/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

#include "gtest/gtest.h"
#include <cstdint>
#include <string>
#include <type_traits>

extern "C" {
#include "opendal.h"
}

#define ASSERT_SIGNATURE(fn, type) \
    static_assert(std::is_same<decltype(&fn), type>::value, #fn " changed its signature")

ASSERT_SIGNATURE(opendal_read_options_new, struct opendal_read_options* (*)(void));
ASSERT_SIGNATURE(opendal_read_options_free, void (*)(struct opendal_read_options*));
ASSERT_SIGNATURE(opendal_read_options_set_range,
    void (*)(struct opendal_read_options*, uint64_t, uint64_t));
ASSERT_SIGNATURE(opendal_read_options_set_range_from,
    void (*)(struct opendal_read_options*, uint64_t));
ASSERT_SIGNATURE(opendal_read_options_set_range_suffix,
    void (*)(struct opendal_read_options*, uint64_t));
ASSERT_SIGNATURE(opendal_read_options_set_version,
    void (*)(struct opendal_read_options*, const char*));
ASSERT_SIGNATURE(opendal_read_options_set_if_match,
    void (*)(struct opendal_read_options*, const char*));
ASSERT_SIGNATURE(opendal_read_options_set_if_none_match,
    void (*)(struct opendal_read_options*, const char*));
ASSERT_SIGNATURE(opendal_read_options_set_if_version_match,
    void (*)(struct opendal_read_options*, const char*));
ASSERT_SIGNATURE(opendal_read_options_set_if_version_not_match,
    void (*)(struct opendal_read_options*, const char*));
ASSERT_SIGNATURE(opendal_read_options_set_if_modified_since,
    void (*)(struct opendal_read_options*, int64_t));
ASSERT_SIGNATURE(opendal_read_options_set_if_unmodified_since,
    void (*)(struct opendal_read_options*, int64_t));
ASSERT_SIGNATURE(opendal_read_options_set_concurrent,
    void (*)(struct opendal_read_options*, uintptr_t));
ASSERT_SIGNATURE(opendal_read_options_set_chunk,
    void (*)(struct opendal_read_options*, uintptr_t));
ASSERT_SIGNATURE(opendal_read_options_set_gap,
    void (*)(struct opendal_read_options*, uintptr_t));
ASSERT_SIGNATURE(opendal_read_options_set_content_length_hint,
    void (*)(struct opendal_read_options*, uint64_t));
ASSERT_SIGNATURE(opendal_read_options_set_override_content_type,
    void (*)(struct opendal_read_options*, const char*));
ASSERT_SIGNATURE(opendal_read_options_set_override_cache_control,
    void (*)(struct opendal_read_options*, const char*));
ASSERT_SIGNATURE(opendal_read_options_set_override_content_disposition,
    void (*)(struct opendal_read_options*, const char*));

TEST(OpendalReadOptionsTest, NullPointerGuards)
{
    opendal_read_options_set_range(nullptr, 1, 2);
    opendal_read_options_set_range_from(nullptr, 1);
    opendal_read_options_set_range_suffix(nullptr, 1);
    opendal_read_options_set_version(nullptr, "value");
    opendal_read_options_set_chunk(nullptr, 1);
    opendal_read_options_set_content_length_hint(nullptr, 1);
}

class OpendalReadOptionsMemoryTest : public ::testing::Test {
protected:
    const opendal_operator* p;

    void SetUp() override
    {
        opendal_operator_options* options = opendal_operator_options_new();
        opendal_operator_options_set(options, "root", "/read-options");
        opendal_operator* op = nullptr;
        ASSERT_EQ(opendal_operator_new("memory", options, &op), nullptr);
        opendal_operator_options_free(options);
        this->p = op;

        uint8_t content[] = "0123456789abcdef";
        opendal_bytes data = {
            .data = content,
            .len = 16,
        };
        ASSERT_EQ(opendal_operator_write(this->p, "file", &data), nullptr);
    }

    void TearDown() override { opendal_operator_free(this->p); }

    // The bytes that reading `path` with `opts` returns, or "error <code>".
    std::string read(const char* path, const opendal_read_options* opts)
    {
        opendal_bytes bytes;
        opendal_error* err = opendal_operator_read_with(this->p, path, opts, &bytes);
        if (err != nullptr) {
            std::string code = "error " + std::to_string(err->code);
            EXPECT_EQ(bytes.data, nullptr);
            opendal_error_free(err);
            return code;
        }
        std::string data(reinterpret_cast<const char*>(bytes.data), bytes.len);
        opendal_bytes_free(&bytes);
        return data;
    }

    static std::string error(opendal_code code) { return "error " + std::to_string(code); }
};

TEST_F(OpendalReadOptionsMemoryTest, ReadRange)
{
    EXPECT_EQ(read("file", nullptr), "0123456789abcdef");
    EXPECT_EQ(read("missing", nullptr), error(OPENDAL_NOT_FOUND));

    opendal_read_options* opts = opendal_read_options_new();
    EXPECT_EQ(read("file", opts), "0123456789abcdef");
    opendal_read_options_set_range(opts, 2, 3);
    EXPECT_EQ(read("file", opts), "234");
    opendal_read_options_set_range_from(opts, 12);
    EXPECT_EQ(read("file", opts), "cdef");
    opendal_read_options_set_range_from(opts, 0);
    EXPECT_EQ(read("file", opts), "0123456789abcdef");

    // On memory, an offset at or past the end returns an empty buffer, and
    // with a chunk an offset past the end fails.
    opendal_read_options_set_range_from(opts, 16);
    EXPECT_EQ(read("file", opts), "");
    opendal_read_options_set_range_from(opts, 100);
    EXPECT_EQ(read("file", opts), "");
    opendal_read_options_set_chunk(opts, 4);
    EXPECT_EQ(read("file", opts), error(OPENDAL_RANGE_NOT_SATISFIED));
    opendal_read_options_free(opts);

    // A zero length past the end reads nothing, also with a chunk, which
    // fails an open-ended read from there.
    opts = opendal_read_options_new();
    opendal_read_options_set_chunk(opts, 4);
    opendal_read_options_set_range(opts, 17, 0);
    EXPECT_EQ(read("file", opts), "");
    opendal_read_options_free(opts);

    // When length is positive, a file that ends before offset plus length
    // fails the read.
    opts = opendal_read_options_new();
    opendal_read_options_set_range(opts, 17, 1);
    EXPECT_EQ(read("file", opts), error(OPENDAL_RANGE_NOT_SATISFIED));
    opendal_read_options_set_range(opts, 10, 100);
    EXPECT_EQ(read("file", opts), error(OPENDAL_UNEXPECTED));
    opendal_read_options_set_range(opts, 100, 4);
    EXPECT_EQ(read("file", opts), error(OPENDAL_RANGE_NOT_SATISFIED));
    opendal_read_options_free(opts);
}

TEST_F(OpendalReadOptionsMemoryTest, ReadRangeSuffix)
{
    opendal_read_options* opts = opendal_read_options_new();
    opendal_read_options_set_range_suffix(opts, 0);
    EXPECT_EQ(read("missing", opts), "");
    opendal_read_options_set_range_suffix(opts, 20);
    EXPECT_EQ(read("file", opts), "0123456789abcdef");

    opendal_read_options_set_range(opts, 2, 3);
    EXPECT_EQ(read("file", opts), "234");
    opendal_read_options_set_range_suffix(opts, 4);
    EXPECT_EQ(read("file", opts), "cdef");
    opendal_read_options_set_range_from(opts, 14);
    EXPECT_EQ(read("file", opts), "ef");
    opendal_read_options_set_range_suffix(opts, 5);
    opendal_read_options_set_limit(opts, 2);
    EXPECT_EQ(read("file", opts), "bc");
    opendal_read_options_set_chunk(opts, 2);
    EXPECT_EQ(read("file", opts), error(OPENDAL_CONFIG_INVALID));
    opendal_read_options_free(opts);
}

// An empty range returns an empty buffer without accessing storage, after
// the options and capabilities are checked.
TEST_F(OpendalReadOptionsMemoryTest, ReadEmptyRange)
{
    opendal_read_options* opts = opendal_read_options_new();
    opendal_read_options_set_range(opts, 0, 0);
    EXPECT_EQ(read("missing", opts), "");
    opendal_read_options_set_range(opts, 100, 0);
    EXPECT_EQ(read("file", opts), "");
    opendal_read_options_set_if_match(opts, "\"x\"");
    EXPECT_EQ(read("missing", opts), error(OPENDAL_UNSUPPORTED));
    opendal_read_options_free(opts);
}

// Memory advertises none of the read version and condition capabilities, so
// each fails before the missing file is found.
TEST_F(OpendalReadOptionsMemoryTest, ReadWithUnsupportedOption)
{
    void (*string_setters[])(opendal_read_options*, const char*) = {
        opendal_read_options_set_version,
        opendal_read_options_set_if_match,
        opendal_read_options_set_if_none_match,
        opendal_read_options_set_if_version_match,
        opendal_read_options_set_if_version_not_match,
    };
    for (auto set : string_setters) {
        opendal_read_options* opts = opendal_read_options_new();
        set(opts, "\"x\"");
        EXPECT_EQ(read("file", opts), error(OPENDAL_UNSUPPORTED));
        EXPECT_EQ(read("missing", opts), error(OPENDAL_UNSUPPORTED));
        set(opts, "");
        EXPECT_EQ(read("file", opts), error(OPENDAL_UNSUPPORTED));
        set(opts, nullptr);
        EXPECT_EQ(read("file", opts), "0123456789abcdef");
        opendal_read_options_free(opts);
    }

    void (*timestamp_setters[])(opendal_read_options*, int64_t) = {
        opendal_read_options_set_if_modified_since,
        opendal_read_options_set_if_unmodified_since,
    };
    for (auto set : timestamp_setters) {
        opendal_read_options* opts = opendal_read_options_new();
        set(opts, 1700000000000);
        EXPECT_EQ(read("file", opts), error(OPENDAL_UNSUPPORTED));
        EXPECT_EQ(read("missing", opts), error(OPENDAL_UNSUPPORTED));
        set(opts, INT64_MIN);
        EXPECT_EQ(read("file", opts), error(OPENDAL_CONFIG_INVALID));
        set(opts, 1700000000000);
        EXPECT_EQ(read("file", opts), error(OPENDAL_UNSUPPORTED));
        opendal_read_options_free(opts);
    }
}

TEST_F(OpendalReadOptionsMemoryTest, ReadWithExecutionOptions)
{
    opendal_read_options* opts = opendal_read_options_new();
    opendal_read_options_set_chunk(opts, 0);
    EXPECT_EQ(read("file", opts), "0123456789abcdef");
    opendal_read_options_set_chunk(opts, 3);
    opendal_read_options_set_concurrent(opts, 4);
    opendal_read_options_set_gap(opts, 0);
    EXPECT_EQ(read("file", opts), "0123456789abcdef");
    opendal_read_options_set_gap(opts, 1u << 30);
    EXPECT_EQ(read("file", opts), "0123456789abcdef");

    // A chunked read of an open-ended range trusts the content length hint
    // instead of asking storage for the length.
    opendal_read_options_set_content_length_hint(opts, 8);
    EXPECT_EQ(read("file", opts), "01234567");
    opendal_read_options_free(opts);

    // Memory ignores the response overrides outside presign.
    opts = opendal_read_options_new();
    opendal_read_options_set_override_content_type(opts, "text/plain");
    opendal_read_options_set_override_cache_control(opts, "no-cache");
    opendal_read_options_set_override_content_disposition(opts, "attachment");
    EXPECT_EQ(read("file", opts), "0123456789abcdef");
    opendal_read_options_free(opts);
}
