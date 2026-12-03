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
#include <map>
#include <string>
#include <type_traits>
#include <utility>

extern "C" {
#include "opendal.h"
}

// opendal_write_options as released before options.rs was generated from
// core. Its members are C ABI, so the generator must keep their order, types,
// and offsets, and these functions with these exact prototypes.
#define ASSERT_SIGNATURE(fn, type) \
    static_assert(std::is_same<decltype(&fn), type>::value, #fn " changed its signature")
#define ASSERT_MEMBER_TYPE(member, type)                                              \
    static_assert(std::is_same<decltype(opendal_write_options::member), type>::value, \
        "opendal_write_options." #member " changed its type")

ASSERT_MEMBER_TYPE(append, bool);
ASSERT_MEMBER_TYPE(cache_control, const char*);
ASSERT_MEMBER_TYPE(content_type, const char*);
ASSERT_MEMBER_TYPE(content_disposition, const char*);
ASSERT_MEMBER_TYPE(content_encoding, const char*);
ASSERT_MEMBER_TYPE(if_match, const char*);
ASSERT_MEMBER_TYPE(if_none_match, const char*);
ASSERT_MEMBER_TYPE(if_not_exists, bool);
ASSERT_MEMBER_TYPE(concurrent, uintptr_t);
ASSERT_MEMBER_TYPE(has_chunk, bool);
ASSERT_MEMBER_TYPE(chunk, uintptr_t);
ASSERT_MEMBER_TYPE(user_metadata, const opendal_write_user_metadata_pair*);
ASSERT_MEMBER_TYPE(user_metadata_len, uintptr_t);
static_assert(std::is_same<decltype(opendal_write_user_metadata_pair::key), const char*>::value,
    "opendal_write_user_metadata_pair.key changed its type");
static_assert(std::is_same<decltype(opendal_write_user_metadata_pair::value), const char*>::value,
    "opendal_write_user_metadata_pair.value changed its type");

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

// Exactly the thirteen members above: a fourteenth member fails here.
static_assert(initializable_with<opendal_write_options>(std::make_index_sequence<13>()),
    "opendal_write_options lost a member");
static_assert(!initializable_with<opendal_write_options>(std::make_index_sequence<14>()),
    "opendal_write_options gained a member");
static_assert(initializable_with<opendal_write_user_metadata_pair>(std::make_index_sequence<2>()),
    "opendal_write_user_metadata_pair lost a member");
static_assert(!initializable_with<opendal_write_user_metadata_pair>(std::make_index_sequence<3>()),
    "opendal_write_user_metadata_pair gained a member");

#if UINTPTR_MAX == UINT64_MAX
static_assert(sizeof(opendal_write_options) == 104, "opendal_write_options changed its size");
static_assert(offsetof(opendal_write_options, append) == 0, "append moved");
static_assert(offsetof(opendal_write_options, cache_control) == 8, "cache_control moved");
static_assert(offsetof(opendal_write_options, content_type) == 16, "content_type moved");
static_assert(offsetof(opendal_write_options, content_disposition) == 24,
    "content_disposition moved");
static_assert(offsetof(opendal_write_options, content_encoding) == 32, "content_encoding moved");
static_assert(offsetof(opendal_write_options, if_match) == 40, "if_match moved");
static_assert(offsetof(opendal_write_options, if_none_match) == 48, "if_none_match moved");
static_assert(offsetof(opendal_write_options, if_not_exists) == 56, "if_not_exists moved");
static_assert(offsetof(opendal_write_options, concurrent) == 64, "concurrent moved");
static_assert(offsetof(opendal_write_options, has_chunk) == 72, "has_chunk moved");
static_assert(offsetof(opendal_write_options, chunk) == 80, "chunk moved");
static_assert(offsetof(opendal_write_options, user_metadata) == 88, "user_metadata moved");
static_assert(offsetof(opendal_write_options, user_metadata_len) == 96,
    "user_metadata_len moved");
static_assert(sizeof(opendal_write_user_metadata_pair) == 16,
    "opendal_write_user_metadata_pair changed its size");
static_assert(offsetof(opendal_write_user_metadata_pair, key) == 0, "key moved");
static_assert(offsetof(opendal_write_user_metadata_pair, value) == 8, "value moved");
#endif

ASSERT_SIGNATURE(opendal_write_options_new, struct opendal_write_options* (*)(void));
ASSERT_SIGNATURE(opendal_write_options_free, void (*)(struct opendal_write_options*));
ASSERT_SIGNATURE(opendal_write_options_set_append, void (*)(struct opendal_write_options*, bool));
ASSERT_SIGNATURE(opendal_write_options_set_cache_control,
    void (*)(struct opendal_write_options*, const char*));
ASSERT_SIGNATURE(opendal_write_options_set_content_type,
    void (*)(struct opendal_write_options*, const char*));
ASSERT_SIGNATURE(opendal_write_options_set_content_disposition,
    void (*)(struct opendal_write_options*, const char*));
ASSERT_SIGNATURE(opendal_write_options_set_content_encoding,
    void (*)(struct opendal_write_options*, const char*));
ASSERT_SIGNATURE(opendal_write_options_set_if_match,
    void (*)(struct opendal_write_options*, const char*));
ASSERT_SIGNATURE(opendal_write_options_set_if_none_match,
    void (*)(struct opendal_write_options*, const char*));
ASSERT_SIGNATURE(opendal_write_options_set_if_not_exists,
    void (*)(struct opendal_write_options*, bool));
ASSERT_SIGNATURE(opendal_write_options_set_concurrent,
    void (*)(struct opendal_write_options*, uintptr_t));
ASSERT_SIGNATURE(opendal_write_options_set_chunk,
    void (*)(struct opendal_write_options*, uintptr_t));
ASSERT_SIGNATURE(opendal_write_options_set_user_metadata,
    void (*)(struct opendal_write_options*, const struct opendal_write_user_metadata_pair*,
        uintptr_t));
ASSERT_SIGNATURE(opendal_operator_write_with,
    struct opendal_error* (*)(const struct opendal_operator*, const char*,
        const struct opendal_bytes*, const struct opendal_write_options*));
ASSERT_SIGNATURE(opendal_operator_write_with_metadata,
    struct opendal_error* (*)(const struct opendal_operator*, const char*,
        const struct opendal_bytes*, const struct opendal_write_options*,
        struct opendal_metadata**));
ASSERT_SIGNATURE(opendal_operator_write_with_cancel,
    struct opendal_error* (*)(const struct opendal_operator*, const char*,
        const struct opendal_bytes*, const struct opendal_write_options*,
        const struct opendal_cancel_token*, struct opendal_metadata**));
ASSERT_SIGNATURE(opendal_operator_writer_with,
    struct opendal_error* (*)(const struct opendal_operator*, const char*,
        const struct opendal_write_options*, struct opendal_writer**));
ASSERT_SIGNATURE(opendal_operator_writer_with_cancel,
    struct opendal_error* (*)(const struct opendal_operator*, const char*,
        const struct opendal_write_options*, const struct opendal_cancel_token*,
        struct opendal_writer**));
ASSERT_SIGNATURE(opendal_operator_presign_write_with,
    struct opendal_error* (*)(const struct opendal_operator*, const char*, uint64_t,
        const struct opendal_write_options*, struct opendal_presigned_request**));
ASSERT_SIGNATURE(opendal_operator_presign_write_with_cancel,
    struct opendal_error* (*)(const struct opendal_operator*, const char*, uint64_t,
        const struct opendal_write_options*, const struct opendal_cancel_token*,
        struct opendal_presigned_request**));

// The setters store the caller's pointers, and the chunk setter also sets
// `has_chunk`.
TEST(OpendalWriteOptionsTest, SettersStoreValues)
{
    // Stack strings and pairs: freeing one of them fails under
    // AddressSanitizer.
    char content_type[] = "text/plain";
    char if_match[] = "\"m\"";
    opendal_write_user_metadata_pair pairs[] = { { "k", "v" } };

    opendal_write_options_set_append(nullptr, true);
    opendal_write_options_set_content_type(nullptr, content_type);
    opendal_write_options_set_concurrent(nullptr, 1);
    opendal_write_options_set_chunk(nullptr, 1);
    opendal_write_options_set_user_metadata(nullptr, pairs, 1);
    opendal_write_options_free(nullptr);

    opendal_write_options* opts = opendal_write_options_new();
    ASSERT_NE(opts, nullptr);
    EXPECT_FALSE(opts->append);
    EXPECT_EQ(opts->cache_control, nullptr);
    EXPECT_EQ(opts->content_type, nullptr);
    EXPECT_EQ(opts->content_disposition, nullptr);
    EXPECT_EQ(opts->content_encoding, nullptr);
    EXPECT_EQ(opts->if_match, nullptr);
    EXPECT_EQ(opts->if_none_match, nullptr);
    EXPECT_FALSE(opts->if_not_exists);
    EXPECT_EQ(opts->concurrent, 0u);
    EXPECT_FALSE(opts->has_chunk);
    EXPECT_EQ(opts->chunk, 0u);
    EXPECT_EQ(opts->user_metadata, nullptr);
    EXPECT_EQ(opts->user_metadata_len, 0u);

    opendal_write_options_set_append(opts, true);
    opendal_write_options_set_content_type(opts, content_type);
    opendal_write_options_set_if_match(opts, if_match);
    opendal_write_options_set_if_not_exists(opts, true);
    opendal_write_options_set_concurrent(opts, 5);
    opendal_write_options_set_chunk(opts, 0);
    opendal_write_options_set_user_metadata(opts, pairs, 1);

    EXPECT_TRUE(opts->append);
    EXPECT_EQ(opts->content_type, content_type);
    EXPECT_EQ(opts->if_match, if_match);
    EXPECT_TRUE(opts->if_not_exists);
    EXPECT_EQ(opts->concurrent, 5u);
    EXPECT_TRUE(opts->has_chunk);
    EXPECT_EQ(opts->chunk, 0u);
    EXPECT_EQ(opts->user_metadata, pairs);
    EXPECT_EQ(opts->user_metadata_len, 1u);

    opendal_write_options_set_content_type(opts, nullptr);
    opendal_write_options_set_user_metadata(opts, nullptr, 0);
    EXPECT_EQ(opts->content_type, nullptr);
    EXPECT_EQ(opts->user_metadata, nullptr);
    EXPECT_EQ(opts->user_metadata_len, 0u);

    opendal_write_options_free(opts);
}

class OpendalWriteOptionsMemoryTest : public ::testing::Test {
protected:
    const opendal_operator* p;

    void SetUp() override
    {
        opendal_operator_options* options = opendal_operator_options_new();
        opendal_operator_options_set(options, "root", "/write-options");
        opendal_operator* op = nullptr;
        ASSERT_EQ(opendal_operator_new("memory", options, &op), nullptr);
        opendal_operator_options_free(options);
        this->p = op;
        ASSERT_EQ(write_with("file", nullptr), "ok");
    }

    void TearDown() override { opendal_operator_free(this->p); }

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

    std::string write_with(const char* path, const opendal_write_options* opts)
    {
        uint8_t content[] = "0123456789";
        opendal_bytes data = {
            .data = content,
            .len = 10,
        };
        return result(opendal_operator_write_with(this->p, path, &data, opts));
    }

    // The result of each step: creating the writer, writing "01234" and
    // "56789" with it, and closing it.
    std::string writer(const char* path, const opendal_write_options* opts)
    {
        opendal_writer* writer = nullptr;
        opendal_error* err = opendal_operator_writer_with(this->p, path, opts, &writer);
        if (err != nullptr) {
            EXPECT_EQ(writer, nullptr);
            return "create " + result(err);
        }
        std::string steps = "create ok";
        for (const char* part : { "01234", "56789" }) {
            opendal_bytes data = {
                .data = (uint8_t*)part,
                .len = 5,
            };
            uintptr_t size = 0;
            steps += ", write " + result(opendal_writer_write(writer, &data, &size));
        }
        steps += ", close " + result(opendal_writer_close(writer));
        opendal_writer_free(writer);
        return steps;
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

    // The user metadata that a stat of path returns, "none" without user
    // metadata, or the stat error.
    std::map<std::string, std::string> user_metadata(const char* path)
    {
        opendal_metadata* meta = nullptr;
        std::map<std::string, std::string> map;
        opendal_error* err = opendal_operator_stat(this->p, path, &meta);
        if (err != nullptr) {
            map["stat"] = result(err);
            return map;
        }
        opendal_metadata_user_metadata* user = opendal_metadata_get_user_metadata(meta);
        if (user == nullptr) {
            map["none"] = "";
        } else {
            const opendal_metadata_user_metadata_pair* pairs = opendal_metadata_user_metadata_pairs(user);
            for (uintptr_t i = 0; i < opendal_metadata_user_metadata_len(user); i++) {
                map[pairs[i].key] = pairs[i].value;
            }
            opendal_metadata_user_metadata_free(user);
        }
        opendal_metadata_free(meta);
        return map;
    }
};

// Memory supports chunk, concurrent, and user metadata. A pair with a NULL key
// or value is skipped, a later pair replaces an earlier one with the same key,
// and a length of 0 leaves user metadata unset.
TEST_F(OpendalWriteOptionsMemoryTest, SupportedOptionsWrite)
{
    const opendal_write_user_metadata_pair pairs[] = {
        { "a", "1" },
        { "b", nullptr },
        { nullptr, "2" },
        { "a", "3" },
        { "c", "4" },
    };
    opendal_write_options* opts = opendal_write_options_new();
    opendal_write_options_set_chunk(opts, 3);
    opendal_write_options_set_concurrent(opts, 2);
    opendal_write_options_set_user_metadata(opts, pairs, 5);
    EXPECT_EQ(writer("chunked", opts), "create ok, write ok, write ok, close ok");
    EXPECT_EQ(read("chunked"), "0123456789");
    std::map<std::string, std::string> want = { { "a", "3" }, { "c", "4" } };
    EXPECT_EQ(user_metadata("chunked"), want);

    opendal_write_options_set_user_metadata(opts, pairs, 0);
    EXPECT_EQ(write_with("empty", opts), "ok");
    std::map<std::string, std::string> none = { { "none", "" } };
    EXPECT_EQ(user_metadata("empty"), none);
    opendal_write_options_free(opts);

    // Stack options work as heap options do.
    opendal_write_options stack = {};
    stack.user_metadata = pairs;
    stack.user_metadata_len = 1;
    EXPECT_EQ(write_with("stack", &stack), "ok");
    want = { { "a", "1" } };
    EXPECT_EQ(user_metadata("stack"), want);
}

// Memory advertises none of append, if_match, and if_none_match, so each
// fails the write and writer creation before storage is accessed, even for a
// missing path.
TEST_F(OpendalWriteOptionsMemoryTest, UnsupportedOptionsFailFirst)
{
    for (int option = 0; option < 3; option++) {
        opendal_write_options* opts = opendal_write_options_new();
        if (option == 0) {
            opendal_write_options_set_append(opts, true);
        } else if (option == 1) {
            opendal_write_options_set_if_match(opts, "\"x\"");
        } else {
            opendal_write_options_set_if_none_match(opts, "\"x\"");
        }
        for (const char* path : { "file", "missing" }) {
            EXPECT_EQ(write_with(path, opts), error(OPENDAL_UNSUPPORTED)) << option << path;
            EXPECT_EQ(writer(path, opts), "create " + error(OPENDAL_UNSUPPORTED)) << option << path;
        }
        opendal_write_options_free(opts);
    }
    EXPECT_EQ(read("missing"), error(OPENDAL_NOT_FOUND));
}

// Creating a writer does not access storage, so on memory an existing file
// fails if_not_exists when the writer closes.
TEST_F(OpendalWriteOptionsMemoryTest, IfNotExistsFailsOnClose)
{
    opendal_write_options* opts = opendal_write_options_new();
    opendal_write_options_set_if_not_exists(opts, true);
    EXPECT_EQ(write_with("file", opts), error(OPENDAL_CONDITION_NOT_MATCH));
    EXPECT_EQ(writer("file", opts),
        "create ok, write ok, write ok, close " + error(OPENDAL_CONDITION_NOT_MATCH));
    EXPECT_EQ(writer("new", opts), "create ok, write ok, write ok, close ok");
    EXPECT_EQ(read("new"), "0123456789");
    opendal_write_options_free(opts);

    opendal_write_options stack = {};
    stack.if_not_exists = true;
    EXPECT_EQ(write_with("new", &stack), error(OPENDAL_CONDITION_NOT_MATCH));
}
