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
#include <type_traits>

extern "C" {
#include "opendal.h"
}

#define ASSERT_SIGNATURE(fn, type) \
    static_assert(std::is_same<decltype(&fn), type>::value, #fn " changed its signature")

ASSERT_SIGNATURE(opendal_stat_options_new, struct opendal_stat_options* (*)(void));
ASSERT_SIGNATURE(opendal_stat_options_free, void (*)(struct opendal_stat_options*));
ASSERT_SIGNATURE(opendal_stat_options_set_version,
    void (*)(struct opendal_stat_options*, const char*));
ASSERT_SIGNATURE(opendal_stat_options_set_if_match,
    void (*)(struct opendal_stat_options*, const char*));
ASSERT_SIGNATURE(opendal_stat_options_set_if_none_match,
    void (*)(struct opendal_stat_options*, const char*));
ASSERT_SIGNATURE(opendal_stat_options_set_if_version_match,
    void (*)(struct opendal_stat_options*, const char*));
ASSERT_SIGNATURE(opendal_stat_options_set_if_version_not_match,
    void (*)(struct opendal_stat_options*, const char*));
ASSERT_SIGNATURE(opendal_stat_options_set_if_modified_since,
    void (*)(struct opendal_stat_options*, int64_t));
ASSERT_SIGNATURE(opendal_stat_options_set_if_unmodified_since,
    void (*)(struct opendal_stat_options*, int64_t));
ASSERT_SIGNATURE(opendal_stat_options_set_override_content_type,
    void (*)(struct opendal_stat_options*, const char*));
ASSERT_SIGNATURE(opendal_stat_options_set_override_cache_control,
    void (*)(struct opendal_stat_options*, const char*));
ASSERT_SIGNATURE(opendal_stat_options_set_override_content_disposition,
    void (*)(struct opendal_stat_options*, const char*));
ASSERT_SIGNATURE(opendal_stat_options_set_checksum,
    void (*)(struct opendal_stat_options*, bool));

TEST(OpendalStatOptionsTest, NullPointerGuards)
{
    opendal_stat_options_set_checksum(nullptr, true);
    opendal_stat_options_set_version(nullptr, "value");
    opendal_stat_options_set_if_modified_since(nullptr, 1);
}

class OpendalStatOptionsMemoryTest : public ::testing::Test {
protected:
    const opendal_operator* p;

    void SetUp() override
    {
        opendal_operator_options* options = opendal_operator_options_new();
        opendal_operator_options_set(options, "root", "/stat-options");
        opendal_operator* op = nullptr;
        ASSERT_EQ(opendal_operator_new("memory", options, &op), nullptr);
        opendal_operator_options_free(options);
        this->p = op;

        uint8_t content[] = "hello";
        opendal_bytes data = {
            .data = content,
            .len = 5,
        };
        ASSERT_EQ(opendal_operator_write(this->p, "file", &data), nullptr);
    }

    void TearDown() override { opendal_operator_free(this->p); }

    // The error code of stat with `opts`, or -1 when it succeeds with the
    // written file's metadata.
    int stat_code(const opendal_stat_options* opts)
    {
        opendal_metadata* meta = nullptr;
        opendal_error* err = opendal_operator_stat_with(this->p, "file", opts, &meta);
        if (err != nullptr) {
            int code = err->code;
            EXPECT_EQ(meta, nullptr);
            opendal_error_free(err);
            return code;
        }
        EXPECT_EQ(opendal_metadata_content_length(meta), 5u);
        opendal_metadata_free(meta);
        return -1;
    }
};

// Memory advertises none of the stat version and condition capabilities and
// ignores the response overrides outside presign.
TEST_F(OpendalStatOptionsMemoryTest, StatWithEachOption)
{
    EXPECT_EQ(stat_code(nullptr), -1);

    opendal_stat_options* opts = opendal_stat_options_new();
    EXPECT_EQ(stat_code(opts), -1);
    opendal_stat_options_set_checksum(opts, true);
    EXPECT_EQ(stat_code(opts), -1);
    opendal_stat_options_set_override_content_type(opts, "text/plain");
    opendal_stat_options_set_override_cache_control(opts, "no-cache");
    opendal_stat_options_set_override_content_disposition(opts, "attachment");
    EXPECT_EQ(stat_code(opts), -1);
    opendal_stat_options_free(opts);

    void (*string_setters[])(opendal_stat_options*, const char*) = {
        opendal_stat_options_set_version,
        opendal_stat_options_set_if_match,
        opendal_stat_options_set_if_none_match,
        opendal_stat_options_set_if_version_match,
        opendal_stat_options_set_if_version_not_match,
    };
    for (auto set : string_setters) {
        opts = opendal_stat_options_new();
        set(opts, "\"x\"");
        EXPECT_EQ(stat_code(opts), OPENDAL_UNSUPPORTED);
        set(opts, "");
        EXPECT_EQ(stat_code(opts), OPENDAL_UNSUPPORTED);
        set(opts, nullptr);
        EXPECT_EQ(stat_code(opts), -1);
        opendal_stat_options_free(opts);
    }

    void (*timestamp_setters[])(opendal_stat_options*, int64_t) = {
        opendal_stat_options_set_if_modified_since,
        opendal_stat_options_set_if_unmodified_since,
    };
    for (auto set : timestamp_setters) {
        opts = opendal_stat_options_new();
        set(opts, 1700000000000);
        EXPECT_EQ(stat_code(opts), OPENDAL_UNSUPPORTED);
        opendal_stat_options_free(opts);
    }
}
