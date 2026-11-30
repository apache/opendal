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

// opendal_reader_options as released before options.rs was generated from
// core. Its members are C ABI, so the generator must keep their order, types,
// and offsets, and these functions with these exact prototypes.
#define ASSERT_SIGNATURE(fn, type) \
    static_assert(std::is_same<decltype(&fn), type>::value, #fn " changed its signature")
#define ASSERT_MEMBER_TYPE(member, type)                                               \
    static_assert(std::is_same<decltype(opendal_reader_options::member), type>::value, \
        "opendal_reader_options." #member " changed its type")

ASSERT_MEMBER_TYPE(version, const char*);
ASSERT_MEMBER_TYPE(if_match, const char*);
ASSERT_MEMBER_TYPE(if_none_match, const char*);
ASSERT_MEMBER_TYPE(has_if_modified_since, bool);
ASSERT_MEMBER_TYPE(if_modified_since, int64_t);
ASSERT_MEMBER_TYPE(has_if_unmodified_since, bool);
ASSERT_MEMBER_TYPE(if_unmodified_since, int64_t);
ASSERT_MEMBER_TYPE(has_content_length_hint, bool);
ASSERT_MEMBER_TYPE(content_length_hint, uint64_t);
ASSERT_MEMBER_TYPE(concurrent, uintptr_t);
ASSERT_MEMBER_TYPE(has_chunk, bool);
ASSERT_MEMBER_TYPE(chunk, uintptr_t);
ASSERT_MEMBER_TYPE(has_gap, bool);
ASSERT_MEMBER_TYPE(gap, uintptr_t);
ASSERT_MEMBER_TYPE(prefetch, uintptr_t);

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
    return decltype(brace_initializable<opendal_reader_options, member_of<I>...>(0))::value;
}

} // namespace

// Exactly the fifteen members above: a sixteenth member fails here.
static_assert(initializable_with(std::make_index_sequence<15>()),
    "opendal_reader_options lost a member");
static_assert(!initializable_with(std::make_index_sequence<16>()),
    "opendal_reader_options gained a member");

#if UINTPTR_MAX == UINT64_MAX
static_assert(sizeof(opendal_reader_options) == 120, "opendal_reader_options changed its size");
static_assert(offsetof(opendal_reader_options, version) == 0, "version moved");
static_assert(offsetof(opendal_reader_options, if_match) == 8, "if_match moved");
static_assert(offsetof(opendal_reader_options, if_none_match) == 16, "if_none_match moved");
static_assert(offsetof(opendal_reader_options, has_if_modified_since) == 24,
    "has_if_modified_since moved");
static_assert(offsetof(opendal_reader_options, if_modified_since) == 32,
    "if_modified_since moved");
static_assert(offsetof(opendal_reader_options, has_if_unmodified_since) == 40,
    "has_if_unmodified_since moved");
static_assert(offsetof(opendal_reader_options, if_unmodified_since) == 48,
    "if_unmodified_since moved");
static_assert(offsetof(opendal_reader_options, has_content_length_hint) == 56,
    "has_content_length_hint moved");
static_assert(offsetof(opendal_reader_options, content_length_hint) == 64,
    "content_length_hint moved");
static_assert(offsetof(opendal_reader_options, concurrent) == 72, "concurrent moved");
static_assert(offsetof(opendal_reader_options, has_chunk) == 80, "has_chunk moved");
static_assert(offsetof(opendal_reader_options, chunk) == 88, "chunk moved");
static_assert(offsetof(opendal_reader_options, has_gap) == 96, "has_gap moved");
static_assert(offsetof(opendal_reader_options, gap) == 104, "gap moved");
static_assert(offsetof(opendal_reader_options, prefetch) == 112, "prefetch moved");
#endif

ASSERT_SIGNATURE(opendal_reader_options_new, struct opendal_reader_options* (*)(void));
ASSERT_SIGNATURE(opendal_reader_options_free, void (*)(struct opendal_reader_options*));
ASSERT_SIGNATURE(opendal_reader_options_set_version,
    void (*)(struct opendal_reader_options*, const char*));
ASSERT_SIGNATURE(opendal_reader_options_set_if_match,
    void (*)(struct opendal_reader_options*, const char*));
ASSERT_SIGNATURE(opendal_reader_options_set_if_none_match,
    void (*)(struct opendal_reader_options*, const char*));
ASSERT_SIGNATURE(opendal_reader_options_set_if_modified_since,
    void (*)(struct opendal_reader_options*, int64_t));
ASSERT_SIGNATURE(opendal_reader_options_set_if_unmodified_since,
    void (*)(struct opendal_reader_options*, int64_t));
ASSERT_SIGNATURE(opendal_reader_options_set_content_length_hint,
    void (*)(struct opendal_reader_options*, uint64_t));
ASSERT_SIGNATURE(opendal_reader_options_set_concurrent,
    void (*)(struct opendal_reader_options*, uintptr_t));
ASSERT_SIGNATURE(opendal_reader_options_set_chunk,
    void (*)(struct opendal_reader_options*, uintptr_t));
ASSERT_SIGNATURE(opendal_reader_options_set_gap,
    void (*)(struct opendal_reader_options*, uintptr_t));
ASSERT_SIGNATURE(opendal_reader_options_set_prefetch,
    void (*)(struct opendal_reader_options*, uintptr_t));
ASSERT_SIGNATURE(opendal_operator_reader_with,
    struct opendal_error* (*)(const struct opendal_operator*, const char*,
        const struct opendal_reader_options*, struct opendal_reader**));
ASSERT_SIGNATURE(opendal_operator_reader_with_cancel,
    struct opendal_error* (*)(const struct opendal_operator*, const char*,
        const struct opendal_reader_options*, const struct opendal_cancel_token*,
        struct opendal_reader**));

// The string setters store the caller's pointer, and the other setters also
// set the matching `has_*` member.
TEST(OpendalReaderOptionsTest, SettersStoreValues)
{
    // Stack strings: freeing one of them fails under AddressSanitizer.
    char version[] = "v1";
    char if_match[] = "\"m\"";
    char if_none_match[] = "\"n\"";

    opendal_reader_options_set_version(nullptr, version);
    opendal_reader_options_set_if_modified_since(nullptr, 1);
    opendal_reader_options_set_content_length_hint(nullptr, 1);
    opendal_reader_options_set_concurrent(nullptr, 1);
    opendal_reader_options_set_chunk(nullptr, 1);
    opendal_reader_options_set_prefetch(nullptr, 1);
    opendal_reader_options_free(nullptr);

    opendal_reader_options* opts = opendal_reader_options_new();
    ASSERT_NE(opts, nullptr);
    EXPECT_EQ(opts->version, nullptr);
    EXPECT_EQ(opts->if_match, nullptr);
    EXPECT_EQ(opts->if_none_match, nullptr);
    EXPECT_FALSE(opts->has_if_modified_since);
    EXPECT_EQ(opts->if_modified_since, 0);
    EXPECT_FALSE(opts->has_if_unmodified_since);
    EXPECT_EQ(opts->if_unmodified_since, 0);
    EXPECT_FALSE(opts->has_content_length_hint);
    EXPECT_EQ(opts->content_length_hint, 0u);
    EXPECT_EQ(opts->concurrent, 0u);
    EXPECT_FALSE(opts->has_chunk);
    EXPECT_EQ(opts->chunk, 0u);
    EXPECT_FALSE(opts->has_gap);
    EXPECT_EQ(opts->gap, 0u);
    EXPECT_EQ(opts->prefetch, 0u);

    opendal_reader_options_set_version(opts, version);
    opendal_reader_options_set_if_match(opts, if_match);
    opendal_reader_options_set_if_none_match(opts, if_none_match);
    opendal_reader_options_set_if_modified_since(opts, 1700000000123);
    opendal_reader_options_set_if_unmodified_since(opts, -1);
    opendal_reader_options_set_content_length_hint(opts, 0);
    opendal_reader_options_set_concurrent(opts, 5);
    opendal_reader_options_set_chunk(opts, 0);
    opendal_reader_options_set_gap(opts, 7);
    opendal_reader_options_set_prefetch(opts, 2);

    EXPECT_EQ(opts->version, version);
    EXPECT_EQ(opts->if_match, if_match);
    EXPECT_EQ(opts->if_none_match, if_none_match);
    EXPECT_TRUE(opts->has_if_modified_since);
    EXPECT_EQ(opts->if_modified_since, 1700000000123);
    EXPECT_TRUE(opts->has_if_unmodified_since);
    EXPECT_EQ(opts->if_unmodified_since, -1);
    EXPECT_TRUE(opts->has_content_length_hint);
    EXPECT_EQ(opts->content_length_hint, 0u);
    EXPECT_EQ(opts->concurrent, 5u);
    EXPECT_TRUE(opts->has_chunk);
    EXPECT_EQ(opts->chunk, 0u);
    EXPECT_TRUE(opts->has_gap);
    EXPECT_EQ(opts->gap, 7u);
    EXPECT_EQ(opts->prefetch, 2u);

    opendal_reader_options_set_version(opts, nullptr);
    EXPECT_EQ(opts->version, nullptr);

    opendal_reader_options_free(opts);
}

class OpendalReaderOptionsMemoryTest : public ::testing::Test {
protected:
    const opendal_operator* p;

    void SetUp() override
    {
        opendal_operator_options* options = opendal_operator_options_new();
        opendal_operator_options_set(options, "root", "/reader-options");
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

    static std::string error(opendal_code code) { return "error " + std::to_string(code); }

    // "create error <code>" when creating the reader fails, otherwise the
    // bytes that reading it to the end returns, or "read error <code>".
    std::string read(const char* path, const opendal_reader_options* opts)
    {
        opendal_reader* reader = nullptr;
        opendal_error* err = opendal_operator_reader_with(this->p, path, opts, &reader);
        if (err != nullptr) {
            std::string result = "create " + error(err->code);
            EXPECT_EQ(reader, nullptr);
            opendal_error_free(err);
            return result;
        }
        std::string data;
        for (;;) {
            uint8_t buf[5];
            uintptr_t n = 0;
            err = opendal_reader_read(reader, buf, sizeof(buf), &n);
            if (err != nullptr) {
                data = "read " + error(err->code);
                opendal_error_free(err);
                break;
            }
            if (n == 0) {
                break;
            }
            data.append(reinterpret_cast<const char*>(buf), n);
        }
        opendal_reader_free(reader);
        return data;
    }
};

// Without a positive chunk, creating a reader does not access storage, so a
// missing file fails the first read instead.
TEST_F(OpendalReaderOptionsMemoryTest, CreateWithoutStat)
{
    EXPECT_EQ(read("file", nullptr), "0123456789abcdef");
    EXPECT_EQ(read("missing", nullptr), "read " + error(OPENDAL_NOT_FOUND));

    opendal_reader_options* opts = opendal_reader_options_new();
    EXPECT_EQ(read("missing", opts), "read " + error(OPENDAL_NOT_FOUND));
    opendal_reader_options_set_chunk(opts, 0);
    opendal_reader_options_set_concurrent(opts, 4);
    opendal_reader_options_set_gap(opts, 0);
    opendal_reader_options_set_prefetch(opts, 2);
    EXPECT_EQ(read("file", opts), "0123456789abcdef");
    EXPECT_EQ(read("missing", opts), "read " + error(OPENDAL_NOT_FOUND));
    opendal_reader_options_free(opts);
}

// A positive chunk without a content length hint stats the file while the
// reader is created; with the hint, the reader trusts it instead.
TEST_F(OpendalReaderOptionsMemoryTest, ChunkStatsOnCreate)
{
    opendal_reader_options* opts = opendal_reader_options_new();
    opendal_reader_options_set_chunk(opts, 4);
    EXPECT_EQ(read("file", opts), "0123456789abcdef");
    EXPECT_EQ(read("missing", opts), "create " + error(OPENDAL_NOT_FOUND));
    opendal_reader_options_set_concurrent(opts, 3);
    opendal_reader_options_set_prefetch(opts, 2);
    opendal_reader_options_set_gap(opts, 1u << 20);
    EXPECT_EQ(read("file", opts), "0123456789abcdef");

    opendal_reader_options_set_content_length_hint(opts, 8);
    EXPECT_EQ(read("file", opts), "01234567");
    EXPECT_EQ(read("missing", opts), "read " + error(OPENDAL_NOT_FOUND));

    // With a hint of 0, no read reaches storage, so a missing file reads as
    // empty.
    opendal_reader_options_set_content_length_hint(opts, 0);
    EXPECT_EQ(read("missing", opts), "");
    opendal_reader_options_free(opts);

    // Stack options work as heap options do.
    opendal_reader_options stack = {};
    stack.has_chunk = true;
    stack.chunk = 4;
    EXPECT_EQ(read("missing", &stack), "create " + error(OPENDAL_NOT_FOUND));
}

// Memory advertises none of the read version and condition capabilities, so
// each fails reader creation before the file is found.
TEST_F(OpendalReaderOptionsMemoryTest, CreateWithUnsupportedOption)
{
    void (*string_setters[])(opendal_reader_options*, const char*) = {
        opendal_reader_options_set_version,
        opendal_reader_options_set_if_match,
        opendal_reader_options_set_if_none_match,
    };
    for (auto set : string_setters) {
        opendal_reader_options* opts = opendal_reader_options_new();
        set(opts, "\"x\"");
        EXPECT_EQ(read("file", opts), "create " + error(OPENDAL_UNSUPPORTED));
        EXPECT_EQ(read("missing", opts), "create " + error(OPENDAL_UNSUPPORTED));
        opendal_reader_options_free(opts);
    }

    void (*timestamp_setters[])(opendal_reader_options*, int64_t) = {
        opendal_reader_options_set_if_modified_since,
        opendal_reader_options_set_if_unmodified_since,
    };
    for (auto set : timestamp_setters) {
        opendal_reader_options* opts = opendal_reader_options_new();
        set(opts, 1700000000000);
        EXPECT_EQ(read("file", opts), "create " + error(OPENDAL_UNSUPPORTED));
        EXPECT_EQ(read("missing", opts), "create " + error(OPENDAL_UNSUPPORTED));
        set(opts, INT64_MIN);
        EXPECT_EQ(read("file", opts), "create " + error(OPENDAL_CONFIG_INVALID));
        opendal_reader_options_free(opts);
    }
}

// Seeking from the end stats the file unless the reader knows its length,
// here from the content length hint or from the stat for a positive chunk.
TEST_F(OpendalReaderOptionsMemoryTest, SeekEndStatsUnlessLengthKnown)
{
    auto seek_end = [this](const char* path, const opendal_reader_options* opts) {
        opendal_reader* reader = nullptr;
        opendal_error* err = opendal_operator_reader_with(this->p, path, opts, &reader);
        if (err != nullptr) {
            std::string result = "create " + error(err->code);
            opendal_error_free(err);
            return result;
        }
        uint64_t pos = 99;
        err = opendal_reader_seek(reader, -4, OPENDAL_SEEK_END, &pos);
        std::string result = std::to_string(pos);
        if (err != nullptr) {
            result = "seek " + error(err->code);
            opendal_error_free(err);
        }
        opendal_reader_free(reader);
        return result;
    };

    opendal_reader_options* opts = opendal_reader_options_new();
    EXPECT_EQ(seek_end("file", opts), "12");
    EXPECT_EQ(seek_end("missing", opts), "seek " + error(OPENDAL_NOT_FOUND));
    opendal_reader_options_set_content_length_hint(opts, 16);
    EXPECT_EQ(seek_end("missing", opts), "12");
    opendal_reader_options_free(opts);

    opts = opendal_reader_options_new();
    opendal_reader_options_set_chunk(opts, 4);
    EXPECT_EQ(seek_end("file", opts), "12");
    opendal_reader_options_free(opts);

    // A successful end-relative seek also gives the reader the length, so a
    // later one does not stat the file again.
    opendal_reader* reader = nullptr;
    ASSERT_EQ(opendal_operator_reader_with(this->p, "file", nullptr, &reader), nullptr);
    uint64_t pos = 0;
    ASSERT_EQ(opendal_reader_seek(reader, 0, OPENDAL_SEEK_END, &pos), nullptr);
    EXPECT_EQ(pos, 16u);
    ASSERT_EQ(opendal_operator_delete(this->p, "file"), nullptr);
    ASSERT_EQ(opendal_reader_seek(reader, -2, OPENDAL_SEEK_END, &pos), nullptr);
    EXPECT_EQ(pos, 14u);
    opendal_reader_free(reader);
    EXPECT_EQ(seek_end("file", nullptr), "seek " + error(OPENDAL_NOT_FOUND));
}
