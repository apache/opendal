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
#include <cstdlib>
#include <string>
#include <type_traits>
#include <unistd.h>
#include <utility>

extern "C" {
#include "opendal.h"
}

// opendal_copy_options as released before options.rs was generated from
// core. Its members are C ABI, so the generator must keep their order, types,
// and offsets, and these functions with these exact prototypes.
#define ASSERT_SIGNATURE(fn, type) \
    static_assert(std::is_same<decltype(&fn), type>::value, #fn " changed its signature")
#define ASSERT_MEMBER_TYPE(member, type)                                             \
    static_assert(std::is_same<decltype(opendal_copy_options::member), type>::value, \
        "opendal_copy_options." #member " changed its type")

ASSERT_MEMBER_TYPE(if_not_exists, bool);
ASSERT_MEMBER_TYPE(if_match, const char*);
ASSERT_MEMBER_TYPE(source_version, const char*);
ASSERT_MEMBER_TYPE(has_source_content_length_hint, bool);
ASSERT_MEMBER_TYPE(source_content_length_hint, uint64_t);
ASSERT_MEMBER_TYPE(concurrent, uintptr_t);
ASSERT_MEMBER_TYPE(has_chunk, bool);
ASSERT_MEMBER_TYPE(chunk, uintptr_t);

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

template <typename T, std::size_t... I>
constexpr bool initializable_with(std::index_sequence<I...>)
{
    return decltype(brace_initializable<T, member_of<I>...>(0))::value;
}

} // namespace

// Exactly the eight members above: a ninth member fails here.
static_assert(initializable_with<opendal_copy_options>(std::make_index_sequence<8>()),
    "opendal_copy_options lost a member");
static_assert(!initializable_with<opendal_copy_options>(std::make_index_sequence<9>()),
    "opendal_copy_options gained a member");

#if UINTPTR_MAX == UINT64_MAX
static_assert(sizeof(opendal_copy_options) == 64, "opendal_copy_options changed its size");
static_assert(offsetof(opendal_copy_options, if_not_exists) == 0, "if_not_exists moved");
static_assert(offsetof(opendal_copy_options, if_match) == 8, "if_match moved");
static_assert(offsetof(opendal_copy_options, source_version) == 16, "source_version moved");
static_assert(offsetof(opendal_copy_options, has_source_content_length_hint) == 24,
    "has_source_content_length_hint moved");
static_assert(offsetof(opendal_copy_options, source_content_length_hint) == 32,
    "source_content_length_hint moved");
static_assert(offsetof(opendal_copy_options, concurrent) == 40, "concurrent moved");
static_assert(offsetof(opendal_copy_options, has_chunk) == 48, "has_chunk moved");
static_assert(offsetof(opendal_copy_options, chunk) == 56, "chunk moved");
#endif

ASSERT_SIGNATURE(opendal_copy_options_new, struct opendal_copy_options* (*)(void));
ASSERT_SIGNATURE(opendal_copy_options_free, void (*)(struct opendal_copy_options*));
ASSERT_SIGNATURE(opendal_copy_options_set_if_not_exists,
    void (*)(struct opendal_copy_options*, bool));
ASSERT_SIGNATURE(opendal_copy_options_set_if_match,
    void (*)(struct opendal_copy_options*, const char*));
ASSERT_SIGNATURE(opendal_copy_options_set_source_version,
    void (*)(struct opendal_copy_options*, const char*));
ASSERT_SIGNATURE(opendal_copy_options_set_source_content_length_hint,
    void (*)(struct opendal_copy_options*, uint64_t));
ASSERT_SIGNATURE(opendal_copy_options_set_concurrent,
    void (*)(struct opendal_copy_options*, uintptr_t));
ASSERT_SIGNATURE(opendal_copy_options_set_chunk,
    void (*)(struct opendal_copy_options*, uintptr_t));
ASSERT_SIGNATURE(opendal_operator_copy_with,
    struct opendal_error* (*)(const struct opendal_operator*, const char*, const char*,
        const struct opendal_copy_options*));
ASSERT_SIGNATURE(opendal_operator_copy_with_cancel,
    struct opendal_error* (*)(const struct opendal_operator*, const char*, const char*,
        const struct opendal_copy_options*, const struct opendal_cancel_token*));
ASSERT_SIGNATURE(opendal_operator_copier_with,
    struct opendal_error* (*)(const struct opendal_operator*, const char*, const char*,
        const struct opendal_copy_options*, struct opendal_copier**));
ASSERT_SIGNATURE(opendal_operator_copier_with_cancel,
    struct opendal_error* (*)(const struct opendal_operator*, const char*, const char*,
        const struct opendal_copy_options*, const struct opendal_cancel_token*,
        struct opendal_copier**));

// The setters store the caller's pointers, and the hint and chunk setters
// also set their `has_*` member.
TEST(OpendalCopyOptionsTest, SettersStoreValues)
{
    // Stack strings: freeing one of them fails under AddressSanitizer.
    char if_match[] = "\"m\"";
    char source_version[] = "v1";

    opendal_copy_options_set_if_not_exists(nullptr, true);
    opendal_copy_options_set_if_match(nullptr, if_match);
    opendal_copy_options_set_source_content_length_hint(nullptr, 1);
    opendal_copy_options_set_chunk(nullptr, 1);
    opendal_copy_options_free(nullptr);

    opendal_copy_options* opts = opendal_copy_options_new();
    ASSERT_NE(opts, nullptr);
    EXPECT_FALSE(opts->if_not_exists);
    EXPECT_EQ(opts->if_match, nullptr);
    EXPECT_EQ(opts->source_version, nullptr);
    EXPECT_FALSE(opts->has_source_content_length_hint);
    EXPECT_EQ(opts->source_content_length_hint, 0u);
    EXPECT_EQ(opts->concurrent, 0u);
    EXPECT_FALSE(opts->has_chunk);
    EXPECT_EQ(opts->chunk, 0u);

    opendal_copy_options_set_if_not_exists(opts, true);
    opendal_copy_options_set_if_match(opts, if_match);
    opendal_copy_options_set_source_version(opts, source_version);
    opendal_copy_options_set_source_content_length_hint(opts, 0);
    opendal_copy_options_set_concurrent(opts, 5);
    opendal_copy_options_set_chunk(opts, 0);

    EXPECT_TRUE(opts->if_not_exists);
    EXPECT_EQ(opts->if_match, if_match);
    EXPECT_EQ(opts->source_version, source_version);
    EXPECT_TRUE(opts->has_source_content_length_hint);
    EXPECT_EQ(opts->source_content_length_hint, 0u);
    EXPECT_EQ(opts->concurrent, 5u);
    EXPECT_TRUE(opts->has_chunk);
    EXPECT_EQ(opts->chunk, 0u);

    opendal_copy_options_set_if_match(opts, nullptr);
    opendal_copy_options_set_source_version(opts, nullptr);
    EXPECT_EQ(opts->if_match, nullptr);
    EXPECT_EQ(opts->source_version, nullptr);

    opendal_copy_options_free(opts);
}

// Memory has no copy, so these tests copy on `fs`, which advertises copy
// without conditions, source versions, or segmented copy.
class OpendalCopyOptionsFsTest : public ::testing::Test {
protected:
    char root[64] = "/tmp/opendal-c-copy-options-XXXXXX";
    const opendal_operator* p = nullptr;

    void SetUp() override
    {
        ASSERT_NE(mkdtemp(root), nullptr);
        opendal_operator_options* options = opendal_operator_options_new();
        opendal_operator_options_set(options, "root", root);
        opendal_operator* op = nullptr;
        ASSERT_EQ(opendal_operator_new("fs", options, &op), nullptr);
        opendal_operator_options_free(options);
        this->p = op;

        uint8_t content[] = "0123456789";
        opendal_bytes data = {
            .data = content,
            .len = 10,
        };
        ASSERT_EQ(result(opendal_operator_write(this->p, "file", &data)), "ok");
    }

    void TearDown() override
    {
        if (this->p != nullptr) {
            for (const char* path : { "file", "copied", "stepped", "dest" }) {
                EXPECT_EQ(result(opendal_operator_delete(this->p, path)), "ok") << path;
            }
            opendal_operator_free(this->p);
        }
        EXPECT_EQ(rmdir(root), 0) << root;
    }

    static std::string result(opendal_error* err)
    {
        if (err == nullptr) {
            return "ok";
        }
        std::string result = "error " + std::to_string(err->code);
        opendal_error_free(err);
        return result;
    }

    static std::string error(opendal_code code) { return "error " + std::to_string(code); }

    std::string copy_with(const char* src, const char* dest, const opendal_copy_options* opts)
    {
        return result(opendal_operator_copy_with(this->p, src, dest, opts));
    }

    // The result of creating the copier and of driving it to the end.
    std::string copier(const char* src, const char* dest, const opendal_copy_options* opts)
    {
        opendal_copier* copier = nullptr;
        opendal_error* err = opendal_operator_copier_with(this->p, src, dest, opts, &copier);
        if (err != nullptr) {
            EXPECT_EQ(copier, nullptr);
            return "create " + result(err);
        }
        bool has_next = true;
        uintptr_t size = 0;
        std::string next = "ok";
        while (has_next && next == "ok") {
            next = result(opendal_copier_next(copier, &size, &has_next));
        }
        opendal_copier_free(copier);
        return "create ok, next " + next;
    }

    std::string read(const char* path)
    {
        opendal_bytes data = {};
        opendal_error* err = opendal_operator_read(this->p, path, &data);
        if (err != nullptr) {
            return result(err);
        }
        std::string content((const char*)data.data, data.len);
        opendal_bytes_free(&data);
        return content;
    }
};

// `fs` cannot split a copy, so it ignores chunk and concurrent, and a hint
// that matches the source changes nothing.
TEST_F(OpendalCopyOptionsFsTest, ExecutionOptionsCopy)
{
    opendal_copy_options* opts = opendal_copy_options_new();
    opendal_copy_options_set_chunk(opts, 3);
    opendal_copy_options_set_concurrent(opts, 4);
    opendal_copy_options_set_source_content_length_hint(opts, 10);
    EXPECT_EQ(copy_with("file", "copied", opts), "ok");
    EXPECT_EQ(read("copied"), "0123456789");
    EXPECT_EQ(copier("file", "stepped", opts), "create ok, next ok");
    EXPECT_EQ(read("stepped"), "0123456789");
    opendal_copy_options_free(opts);

    // Stack options work as heap options do, and copy over an existing file.
    opendal_copy_options stack = {};
    stack.has_chunk = true;
    stack.chunk = 3;
    EXPECT_EQ(copy_with("file", "copied", &stack), "ok");
    EXPECT_EQ(read("copied"), "0123456789");
}

// `fs` advertises none of if_not_exists, if_match, and source_version, so
// each fails the copy and the copier creation before storage is accessed,
// even for a missing source.
TEST_F(OpendalCopyOptionsFsTest, UnsupportedOptionsFailFirst)
{
    for (int option = 0; option < 3; option++) {
        opendal_copy_options* opts = opendal_copy_options_new();
        if (option == 0) {
            opendal_copy_options_set_if_not_exists(opts, true);
        } else if (option == 1) {
            opendal_copy_options_set_if_match(opts, "\"x\"");
        } else {
            opendal_copy_options_set_source_version(opts, "v1");
        }
        for (const char* src : { "file", "missing" }) {
            EXPECT_EQ(copy_with(src, "dest", opts), error(OPENDAL_UNSUPPORTED)) << option << src;
            EXPECT_EQ(copier(src, "dest", opts), "create " + error(OPENDAL_UNSUPPORTED))
                << option << src;
        }
        opendal_copy_options_free(opts);
    }
    EXPECT_EQ(read("dest"), error(OPENDAL_NOT_FOUND));

    opendal_copy_options stack = {};
    stack.if_not_exists = true;
    EXPECT_EQ(copy_with("file", "dest", &stack), error(OPENDAL_UNSUPPORTED));
}

// Without a condition, a missing source fails the copy with
// OPENDAL_NOT_FOUND. Creating a copier does not access storage, so the
// copier fails on its first step.
TEST_F(OpendalCopyOptionsFsTest, MissingSourceFails)
{
    opendal_copy_options* opts = opendal_copy_options_new();
    opendal_copy_options_set_concurrent(opts, 2);
    EXPECT_EQ(copy_with("missing", "dest", opts), error(OPENDAL_NOT_FOUND));
    EXPECT_EQ(copier("missing", "dest", opts), "create ok, next " + error(OPENDAL_NOT_FOUND));
    opendal_copy_options_free(opts);
}
