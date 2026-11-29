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
#include <string>
#include <type_traits>
#include <utility>

extern "C" {
#include "opendal.h"
}

// opendal_read_options as released before options.rs was generated from core.
// Its members are C ABI, so the generator must keep their order, types, and
// offsets, and these functions with these exact prototypes.
#define ASSERT_SIGNATURE(fn, type) \
    static_assert(std::is_same<decltype(&fn), type>::value, #fn " changed its signature")
#define ASSERT_MEMBER_TYPE(member, type)                                             \
    static_assert(std::is_same<decltype(opendal_read_options::member), type>::value, \
        "opendal_read_options." #member " changed its type")

ASSERT_MEMBER_TYPE(offset, uint64_t);
ASSERT_MEMBER_TYPE(has_length, bool);
ASSERT_MEMBER_TYPE(length, uint64_t);
ASSERT_MEMBER_TYPE(version, const char*);
ASSERT_MEMBER_TYPE(if_match, const char*);
ASSERT_MEMBER_TYPE(if_none_match, const char*);
ASSERT_MEMBER_TYPE(has_if_modified_since, bool);
ASSERT_MEMBER_TYPE(if_modified_since, int64_t);
ASSERT_MEMBER_TYPE(has_if_unmodified_since, bool);
ASSERT_MEMBER_TYPE(if_unmodified_since, int64_t);
ASSERT_MEMBER_TYPE(concurrent, uintptr_t);
ASSERT_MEMBER_TYPE(has_chunk, bool);
ASSERT_MEMBER_TYPE(chunk, uintptr_t);
ASSERT_MEMBER_TYPE(has_gap, bool);
ASSERT_MEMBER_TYPE(gap, uintptr_t);
ASSERT_MEMBER_TYPE(has_content_length_hint, bool);
ASSERT_MEMBER_TYPE(content_length_hint, uint64_t);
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

template <std::size_t>
using member_of = any_member;

template <std::size_t... I>
constexpr bool initializable_with(std::index_sequence<I...>)
{
    return decltype(brace_initializable<opendal_read_options, member_of<I>...>(0))::value;
}

} // namespace

// Exactly the twenty members above: a twenty-first member fails here.
static_assert(initializable_with(std::make_index_sequence<20>()),
    "opendal_read_options lost a member");
static_assert(!initializable_with(std::make_index_sequence<21>()),
    "opendal_read_options gained a member");

#if UINTPTR_MAX == UINT64_MAX
static_assert(sizeof(opendal_read_options) == 160, "opendal_read_options changed its size");
static_assert(offsetof(opendal_read_options, offset) == 0, "offset moved");
static_assert(offsetof(opendal_read_options, has_length) == 8, "has_length moved");
static_assert(offsetof(opendal_read_options, length) == 16, "length moved");
static_assert(offsetof(opendal_read_options, version) == 24, "version moved");
static_assert(offsetof(opendal_read_options, if_match) == 32, "if_match moved");
static_assert(offsetof(opendal_read_options, if_none_match) == 40, "if_none_match moved");
static_assert(offsetof(opendal_read_options, has_if_modified_since) == 48,
    "has_if_modified_since moved");
static_assert(offsetof(opendal_read_options, if_modified_since) == 56, "if_modified_since moved");
static_assert(offsetof(opendal_read_options, has_if_unmodified_since) == 64,
    "has_if_unmodified_since moved");
static_assert(offsetof(opendal_read_options, if_unmodified_since) == 72,
    "if_unmodified_since moved");
static_assert(offsetof(opendal_read_options, concurrent) == 80, "concurrent moved");
static_assert(offsetof(opendal_read_options, has_chunk) == 88, "has_chunk moved");
static_assert(offsetof(opendal_read_options, chunk) == 96, "chunk moved");
static_assert(offsetof(opendal_read_options, has_gap) == 104, "has_gap moved");
static_assert(offsetof(opendal_read_options, gap) == 112, "gap moved");
static_assert(offsetof(opendal_read_options, has_content_length_hint) == 120,
    "has_content_length_hint moved");
static_assert(offsetof(opendal_read_options, content_length_hint) == 128,
    "content_length_hint moved");
static_assert(offsetof(opendal_read_options, override_content_type) == 136,
    "override_content_type moved");
static_assert(offsetof(opendal_read_options, override_cache_control) == 144,
    "override_cache_control moved");
static_assert(offsetof(opendal_read_options, override_content_disposition) == 152,
    "override_content_disposition moved");
#endif

ASSERT_SIGNATURE(opendal_read_options_new, struct opendal_read_options* (*)(void));
ASSERT_SIGNATURE(opendal_read_options_free, void (*)(struct opendal_read_options*));
ASSERT_SIGNATURE(opendal_read_options_set_range,
    void (*)(struct opendal_read_options*, uint64_t, uint64_t));
ASSERT_SIGNATURE(opendal_read_options_set_range_from,
    void (*)(struct opendal_read_options*, uint64_t));
ASSERT_SIGNATURE(opendal_read_options_set_version,
    void (*)(struct opendal_read_options*, const char*));
ASSERT_SIGNATURE(opendal_read_options_set_if_match,
    void (*)(struct opendal_read_options*, const char*));
ASSERT_SIGNATURE(opendal_read_options_set_if_none_match,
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

// The string setters store the caller's pointer, the range setters set
// `offset`, `has_length`, and `length`, and the other setters also set the
// matching `has_*` member.
TEST(OpendalReadOptionsTest, SettersStoreValues)
{
    // Stack strings: freeing one of them fails under AddressSanitizer.
    char version[] = "v1";
    char if_match[] = "\"m\"";
    char if_none_match[] = "\"n\"";
    char content_type[] = "text/plain";
    char cache_control[] = "no-cache";
    char content_disposition[] = "attachment";

    opendal_read_options_set_range(nullptr, 1, 2);
    opendal_read_options_set_range_from(nullptr, 1);
    opendal_read_options_set_version(nullptr, version);
    opendal_read_options_set_chunk(nullptr, 1);
    opendal_read_options_set_content_length_hint(nullptr, 1);

    opendal_read_options* opts = opendal_read_options_new();
    ASSERT_NE(opts, nullptr);
    EXPECT_EQ(opts->offset, 0u);
    EXPECT_FALSE(opts->has_length);
    EXPECT_EQ(opts->length, 0u);
    EXPECT_EQ(opts->version, nullptr);
    EXPECT_EQ(opts->if_match, nullptr);
    EXPECT_EQ(opts->if_none_match, nullptr);
    EXPECT_FALSE(opts->has_if_modified_since);
    EXPECT_EQ(opts->if_modified_since, 0);
    EXPECT_FALSE(opts->has_if_unmodified_since);
    EXPECT_EQ(opts->if_unmodified_since, 0);
    EXPECT_EQ(opts->concurrent, 0u);
    EXPECT_FALSE(opts->has_chunk);
    EXPECT_EQ(opts->chunk, 0u);
    EXPECT_FALSE(opts->has_gap);
    EXPECT_EQ(opts->gap, 0u);
    EXPECT_FALSE(opts->has_content_length_hint);
    EXPECT_EQ(opts->content_length_hint, 0u);
    EXPECT_EQ(opts->override_content_type, nullptr);
    EXPECT_EQ(opts->override_cache_control, nullptr);
    EXPECT_EQ(opts->override_content_disposition, nullptr);

    opendal_read_options_set_range(opts, 3, 4);
    opendal_read_options_set_version(opts, version);
    opendal_read_options_set_if_match(opts, if_match);
    opendal_read_options_set_if_none_match(opts, if_none_match);
    opendal_read_options_set_if_modified_since(opts, 1700000000123);
    opendal_read_options_set_if_unmodified_since(opts, -1);
    opendal_read_options_set_concurrent(opts, 5);
    opendal_read_options_set_chunk(opts, 0);
    opendal_read_options_set_gap(opts, 7);
    opendal_read_options_set_content_length_hint(opts, 0);
    opendal_read_options_set_override_content_type(opts, content_type);
    opendal_read_options_set_override_cache_control(opts, cache_control);
    opendal_read_options_set_override_content_disposition(opts, content_disposition);

    EXPECT_EQ(opts->offset, 3u);
    EXPECT_TRUE(opts->has_length);
    EXPECT_EQ(opts->length, 4u);
    EXPECT_EQ(opts->version, version);
    EXPECT_EQ(opts->if_match, if_match);
    EXPECT_EQ(opts->if_none_match, if_none_match);
    EXPECT_TRUE(opts->has_if_modified_since);
    EXPECT_EQ(opts->if_modified_since, 1700000000123);
    EXPECT_TRUE(opts->has_if_unmodified_since);
    EXPECT_EQ(opts->if_unmodified_since, -1);
    EXPECT_EQ(opts->concurrent, 5u);
    EXPECT_TRUE(opts->has_chunk);
    EXPECT_EQ(opts->chunk, 0u);
    EXPECT_TRUE(opts->has_gap);
    EXPECT_EQ(opts->gap, 7u);
    EXPECT_TRUE(opts->has_content_length_hint);
    EXPECT_EQ(opts->content_length_hint, 0u);
    EXPECT_EQ(opts->override_content_type, content_type);
    EXPECT_EQ(opts->override_cache_control, cache_control);
    EXPECT_EQ(opts->override_content_disposition, content_disposition);

    opendal_read_options_set_range_from(opts, 9);
    EXPECT_EQ(opts->offset, 9u);
    EXPECT_FALSE(opts->has_length);
    EXPECT_EQ(opts->length, 0u);

    opendal_read_options_set_version(opts, nullptr);
    EXPECT_EQ(opts->version, nullptr);

    opendal_read_options_free(opts);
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
    };
    for (auto set : string_setters) {
        opendal_read_options* opts = opendal_read_options_new();
        set(opts, "\"x\"");
        EXPECT_EQ(read("file", opts), error(OPENDAL_UNSUPPORTED));
        EXPECT_EQ(read("missing", opts), error(OPENDAL_UNSUPPORTED));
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
