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
#include <cstddef>
#include <cstdint>
#include <type_traits>
#include <utility>

extern "C" {
#include "opendal.h"
}

// opendal_stat_options as released before options.rs was generated from core.
// Its members are C ABI, so the generator must keep their order, types, and
// offsets, and these functions with these exact prototypes.
#define ASSERT_SIGNATURE(fn, type) \
    static_assert(std::is_same<decltype(&fn), type>::value, #fn " changed its signature")
#define ASSERT_MEMBER_TYPE(member, type)                                             \
    static_assert(std::is_same<decltype(opendal_stat_options::member), type>::value, \
        "opendal_stat_options." #member " changed its type")

ASSERT_MEMBER_TYPE(version, const char*);
ASSERT_MEMBER_TYPE(if_match, const char*);
ASSERT_MEMBER_TYPE(if_none_match, const char*);
ASSERT_MEMBER_TYPE(has_if_modified_since, bool);
ASSERT_MEMBER_TYPE(if_modified_since, int64_t);
ASSERT_MEMBER_TYPE(has_if_unmodified_since, bool);
ASSERT_MEMBER_TYPE(if_unmodified_since, int64_t);
ASSERT_MEMBER_TYPE(override_content_type, const char*);
ASSERT_MEMBER_TYPE(override_cache_control, const char*);
ASSERT_MEMBER_TYPE(override_content_disposition, const char*);

namespace {

// Converts to any member type, so brace initialization with N of these
// compiles only when the aggregate has at least N members.
struct any_member {
    template <typename T>
    operator T() const;
};

template <typename T, typename... Args>
auto brace_initializable(int) -> decltype(void(T { std::declval<Args>()... }), std::true_type {});
template <typename T, typename... Args>
std::false_type brace_initializable(...);

} // namespace

// Exactly the ten members above: an eleventh member fails here.
static_assert(decltype(brace_initializable<opendal_stat_options,
                  any_member, any_member, any_member, any_member, any_member,
                  any_member, any_member, any_member, any_member, any_member>(0))::value,
    "opendal_stat_options lost a member");
static_assert(!decltype(brace_initializable<opendal_stat_options,
                  any_member, any_member, any_member, any_member, any_member,
                  any_member, any_member, any_member, any_member, any_member, any_member>(0))::value,
    "opendal_stat_options gained a member");

#if UINTPTR_MAX == UINT64_MAX
static_assert(sizeof(opendal_stat_options) == 80, "opendal_stat_options changed its size");
static_assert(offsetof(opendal_stat_options, version) == 0, "version moved");
static_assert(offsetof(opendal_stat_options, if_match) == 8, "if_match moved");
static_assert(offsetof(opendal_stat_options, if_none_match) == 16, "if_none_match moved");
static_assert(offsetof(opendal_stat_options, has_if_modified_since) == 24,
    "has_if_modified_since moved");
static_assert(offsetof(opendal_stat_options, if_modified_since) == 32, "if_modified_since moved");
static_assert(offsetof(opendal_stat_options, has_if_unmodified_since) == 40,
    "has_if_unmodified_since moved");
static_assert(offsetof(opendal_stat_options, if_unmodified_since) == 48,
    "if_unmodified_since moved");
static_assert(offsetof(opendal_stat_options, override_content_type) == 56,
    "override_content_type moved");
static_assert(offsetof(opendal_stat_options, override_cache_control) == 64,
    "override_cache_control moved");
static_assert(offsetof(opendal_stat_options, override_content_disposition) == 72,
    "override_content_disposition moved");
#endif

ASSERT_SIGNATURE(opendal_stat_options_new, struct opendal_stat_options* (*)(void));
ASSERT_SIGNATURE(opendal_stat_options_free, void (*)(struct opendal_stat_options*));
ASSERT_SIGNATURE(opendal_stat_options_set_version,
    void (*)(struct opendal_stat_options*, const char*));
ASSERT_SIGNATURE(opendal_stat_options_set_if_match,
    void (*)(struct opendal_stat_options*, const char*));
ASSERT_SIGNATURE(opendal_stat_options_set_if_none_match,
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

// The string setters store the caller's pointer, and the timestamp setters
// also set the matching `has_*` member.
TEST(OpendalStatOptionsTest, SettersStoreValues)
{
    // Stack strings: freeing one of them fails under AddressSanitizer.
    char version[] = "v1";
    char if_match[] = "\"m\"";
    char if_none_match[] = "\"n\"";
    char content_type[] = "text/plain";
    char cache_control[] = "no-cache";
    char content_disposition[] = "attachment";

    opendal_stat_options_set_version(nullptr, version);
    opendal_stat_options_set_if_modified_since(nullptr, 1);

    opendal_stat_options* opts = opendal_stat_options_new();
    ASSERT_NE(opts, nullptr);
    EXPECT_EQ(opts->version, nullptr);
    EXPECT_EQ(opts->if_match, nullptr);
    EXPECT_EQ(opts->if_none_match, nullptr);
    EXPECT_FALSE(opts->has_if_modified_since);
    EXPECT_EQ(opts->if_modified_since, 0);
    EXPECT_FALSE(opts->has_if_unmodified_since);
    EXPECT_EQ(opts->if_unmodified_since, 0);
    EXPECT_EQ(opts->override_content_type, nullptr);
    EXPECT_EQ(opts->override_cache_control, nullptr);
    EXPECT_EQ(opts->override_content_disposition, nullptr);

    opendal_stat_options_set_version(opts, version);
    opendal_stat_options_set_if_match(opts, if_match);
    opendal_stat_options_set_if_none_match(opts, if_none_match);
    opendal_stat_options_set_if_modified_since(opts, 1700000000123);
    opendal_stat_options_set_if_unmodified_since(opts, -1);
    opendal_stat_options_set_override_content_type(opts, content_type);
    opendal_stat_options_set_override_cache_control(opts, cache_control);
    opendal_stat_options_set_override_content_disposition(opts, content_disposition);

    EXPECT_EQ(opts->version, version);
    EXPECT_EQ(opts->if_match, if_match);
    EXPECT_EQ(opts->if_none_match, if_none_match);
    EXPECT_TRUE(opts->has_if_modified_since);
    EXPECT_EQ(opts->if_modified_since, 1700000000123);
    EXPECT_TRUE(opts->has_if_unmodified_since);
    EXPECT_EQ(opts->if_unmodified_since, -1);
    EXPECT_EQ(opts->override_content_type, content_type);
    EXPECT_EQ(opts->override_cache_control, cache_control);
    EXPECT_EQ(opts->override_content_disposition, content_disposition);

    opendal_stat_options_set_version(opts, nullptr);
    EXPECT_EQ(opts->version, nullptr);

    opendal_stat_options_free(opts);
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
    opendal_stat_options_set_override_content_type(opts, "text/plain");
    opendal_stat_options_set_override_cache_control(opts, "no-cache");
    opendal_stat_options_set_override_content_disposition(opts, "attachment");
    EXPECT_EQ(stat_code(opts), -1);
    opendal_stat_options_free(opts);

    void (*string_setters[])(opendal_stat_options*, const char*) = {
        opendal_stat_options_set_version,
        opendal_stat_options_set_if_match,
        opendal_stat_options_set_if_none_match,
    };
    for (auto set : string_setters) {
        opts = opendal_stat_options_new();
        set(opts, "\"x\"");
        EXPECT_EQ(stat_code(opts), OPENDAL_UNSUPPORTED);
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
