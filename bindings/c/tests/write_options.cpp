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
#include <cstring>
#include <map>
#include <memory>
#include <string>
#include <type_traits>
#include <utility>

extern "C" {
#include "opendal.h"
}

#define ASSERT_SIGNATURE(fn, type) \
    static_assert(std::is_same<decltype(&fn), type>::value, #fn " changed its signature")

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

static_assert(initializable_with<opendal_write_user_metadata_pair>(std::make_index_sequence<2>()),
    "opendal_write_user_metadata_pair lost a member");
static_assert(!initializable_with<opendal_write_user_metadata_pair>(std::make_index_sequence<3>()),
    "opendal_write_user_metadata_pair gained a member");

#if UINTPTR_MAX == UINT64_MAX
static_assert(sizeof(opendal_write_user_metadata_pair) == 16,
    "opendal_write_user_metadata_pair changed its size");
static_assert(offsetof(opendal_write_user_metadata_pair, key) == 0, "key moved");
static_assert(offsetof(opendal_write_user_metadata_pair, value) == 8, "value moved");
#endif

ASSERT_SIGNATURE(opendal_write_options_new, struct opendal_write_options* (*)(void));
ASSERT_SIGNATURE(opendal_write_options_free, void (*)(struct opendal_write_options*));
ASSERT_SIGNATURE(opendal_write_options_set_checksum,
    struct opendal_error* (*)(struct opendal_write_options*, const char*, const uint8_t*, uintptr_t));
ASSERT_SIGNATURE(opendal_write_options_set_append, void (*)(struct opendal_write_options*, bool));
ASSERT_SIGNATURE(opendal_write_options_set_cache_control,
    void (*)(struct opendal_write_options*, const char*));
ASSERT_SIGNATURE(opendal_write_options_set_content_type,
    void (*)(struct opendal_write_options*, const char*));
ASSERT_SIGNATURE(opendal_write_options_set_content_disposition,
    void (*)(struct opendal_write_options*, const char*));
ASSERT_SIGNATURE(opendal_write_options_set_content_encoding,
    void (*)(struct opendal_write_options*, const char*));
ASSERT_SIGNATURE(opendal_write_options_set_content_language,
    void (*)(struct opendal_write_options*, const char*));
ASSERT_SIGNATURE(opendal_write_options_set_if_match,
    void (*)(struct opendal_write_options*, const char*));
ASSERT_SIGNATURE(opendal_write_options_set_if_none_match,
    void (*)(struct opendal_write_options*, const char*));
ASSERT_SIGNATURE(opendal_write_options_set_if_version_match,
    void (*)(struct opendal_write_options*, const char*));
ASSERT_SIGNATURE(opendal_write_options_set_if_version_not_match,
    void (*)(struct opendal_write_options*, const char*));
ASSERT_SIGNATURE(opendal_write_options_set_if_not_changed,
    void (*)(struct opendal_write_options*, const struct opendal_metadata*));
ASSERT_SIGNATURE(opendal_write_options_set_if_not_exists,
    void (*)(struct opendal_write_options*, bool));
ASSERT_SIGNATURE(opendal_write_options_set_concurrent,
    void (*)(struct opendal_write_options*, uintptr_t));
ASSERT_SIGNATURE(opendal_write_options_set_expires,
    void (*)(struct opendal_write_options*, uint64_t));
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

TEST(OpendalWriteOptionsTest, NullPointerGuards)
{
    const opendal_write_user_metadata_pair pairs[] = { { "k", "v" } };
    opendal_write_options_set_if_not_changed(nullptr, nullptr);
    opendal_write_options_set_append(nullptr, true);
    opendal_write_options_set_content_type(nullptr, "value");
    opendal_write_options_set_content_language(nullptr, "en");
    opendal_write_options_set_expires(nullptr, 1);
    opendal_write_options_set_concurrent(nullptr, 1);
    opendal_write_options_set_chunk(nullptr, 1);
    opendal_write_options_set_user_metadata(nullptr, pairs, 1);
    opendal_write_options_free(nullptr);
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

    void expect_content_headers(const char* path, const char* type, const char* language)
    {
        opendal_metadata* meta = nullptr;
        ASSERT_EQ(opendal_operator_stat(this->p, path, &meta), nullptr);
        char* actual = opendal_metadata_content_type(meta);
        EXPECT_STREQ(actual, type);
        opendal_string_free(actual);
        actual = opendal_metadata_content_language(meta);
        EXPECT_STREQ(actual, language);
        opendal_string_free(actual);
        opendal_metadata_free(meta);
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

TEST_F(OpendalWriteOptionsMemoryTest, CacheControlAlone)
{
    auto* opts = opendal_write_options_new();
    opendal_write_options_set_cache_control(opts, "max-age=60");
    const auto written = write_with("cache-control", opts);
    opendal_write_options_free(opts);
    ASSERT_EQ(written, "ok");

    opendal_metadata* meta = nullptr;
    ASSERT_EQ(result(opendal_operator_stat(p, "cache-control", &meta)), "ok");
    ASSERT_NE(meta, nullptr);
    char* actual = opendal_metadata_cache_control(meta);
    EXPECT_STREQ(actual, "max-age=60");
    opendal_string_free(actual);
    opendal_metadata_free(meta);
}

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

    opendal_write_options_set_user_metadata(opts, pairs + 1, 2);
    EXPECT_EQ(write_with("skipped-pairs", opts), "ok");
    EXPECT_TRUE(user_metadata("skipped-pairs").empty());

    opendal_write_options_set_user_metadata(opts, pairs, 1);
    EXPECT_EQ(write_with("reset", opts), "ok");
    want = { { "a", "1" } };
    EXPECT_EQ(user_metadata("reset"), want);
    opendal_write_options_free(opts);
}

TEST_F(OpendalWriteOptionsMemoryTest, OwnsInputsAndSnapshotsWriterOptions)
{
    // Spell out the UTF-8 bytes to keep the fixture portable across source encodings.
    constexpr char utf8_value[] = { 'c', 'a', 'f', '\xc3', '\xa9', '\0' };
    auto content_type = std::make_unique<char[]>(sizeof("text/plain"));
    char language[] = "fr-CA, en";
    auto key = std::make_unique<char[]>(sizeof("key"));
    auto value = std::make_unique<char[]>(sizeof(utf8_value));
    auto pairs = std::make_unique<opendal_write_user_metadata_pair[]>(1);
    std::strcpy(content_type.get(), "text/plain");
    std::strcpy(key.get(), "key");
    std::strcpy(value.get(), utf8_value);
    pairs[0] = { key.get(), value.get() };

    opendal_write_options* opts = opendal_write_options_new();
    opendal_write_options_set_content_type(opts, content_type.get());
    opendal_write_options_set_content_language(opts, language);
    opendal_write_options_set_user_metadata(opts, pairs.get(), 1);

    // Keep the input buffers valid while checking that later edits have no effect.
    content_type[0] = 'X';
    language[0] = 'X';
    key[0] = 'X';
    value[0] = 'X';
    EXPECT_EQ(write_with("edited-strings", opts), "ok");
    expect_content_headers("edited-strings", "text/plain", "fr-CA, en");
    const std::map<std::string, std::string> expected = { { "key", utf8_value } };
    EXPECT_EQ(user_metadata("edited-strings"), expected);
    pairs[0] = { "other", "pair" };
    EXPECT_EQ(write_with("edited-pairs", opts), "ok");
    EXPECT_EQ(user_metadata("edited-pairs"), expected);

    pairs.reset();
    key.reset();
    value.reset();
    content_type.reset();
    opendal_writer* writer = nullptr;
    ASSERT_EQ(opendal_operator_writer_with_cancel(this->p, "streamed", opts, nullptr, &writer),
        nullptr);

    opendal_write_options_set_content_type(opts, "");
    opendal_write_options_set_content_language(opts, "");
    opendal_write_options_set_user_metadata(opts, nullptr, 1);
    EXPECT_EQ(write_with("empty", opts), "ok");
    expect_content_headers("empty", "", "");
    const std::map<std::string, std::string> absent = { { "none", "" } };
    EXPECT_EQ(user_metadata("empty"), absent);
    opendal_write_options_set_content_type(opts, nullptr);
    opendal_write_options_set_content_language(opts, nullptr);
    EXPECT_EQ(write_with("cleared", opts), "ok");
    expect_content_headers("cleared", nullptr, nullptr);
    expect_content_headers("file", nullptr, nullptr); // Written with NULL options.
    opendal_write_options_free(opts);

    uint8_t content[] = "streamed bytes";
    opendal_bytes data = { .data = content, .len = sizeof(content) - 1 };
    uintptr_t written = 0;
    EXPECT_EQ(opendal_writer_write(writer, &data, &written), nullptr);
    EXPECT_EQ(written, data.len);
    EXPECT_EQ(opendal_writer_close(writer), nullptr);
    opendal_writer_free(writer);
    EXPECT_EQ(read("streamed"), "streamed bytes");
    expect_content_headers("streamed", "text/plain", "fr-CA, en");
    EXPECT_EQ(user_metadata("streamed"), expected);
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

TEST_F(OpendalWriteOptionsMemoryTest, IfNotChangedCopiesAndClearsMetadata)
{
    opendal_metadata* meta = nullptr;
    ASSERT_EQ(opendal_operator_stat(p, "file", &meta), nullptr);
    opendal_write_options* opts = opendal_write_options_new();
    opendal_write_options_set_if_not_changed(opts, meta);
    opendal_metadata_free(meta);
    // Memory stat has no version or ETag.
    EXPECT_EQ(write_with("file", opts), error(OPENDAL_CONFIG_INVALID));
    EXPECT_EQ(writer("file", opts), "create " + error(OPENDAL_CONFIG_INVALID));

    meta = opendal_metadata_new_for_condition("v1", "\"old\"");
    ASSERT_NE(meta, nullptr);
    opendal_write_options_set_if_not_changed(opts, meta);
    opendal_metadata_free(meta);
    EXPECT_EQ(write_with("file", opts), error(OPENDAL_UNSUPPORTED));
    opendal_write_options_set_if_match(opts, "\"other\"");
    EXPECT_EQ(write_with("file", opts), error(OPENDAL_CONDITION_NOT_MATCH));
    EXPECT_EQ(writer("file", opts), "create " + error(OPENDAL_CONDITION_NOT_MATCH));
    opendal_write_options_set_if_match(opts, nullptr);

    meta = opendal_metadata_new_for_condition("v1", "W/\"old\"");
    ASSERT_NE(meta, nullptr);
    opendal_write_options_set_if_not_changed(opts, meta);
    opendal_metadata_free(meta);
    opendal_write_options_set_if_version_match(opts, "v2");
    EXPECT_EQ(write_with("file", opts), error(OPENDAL_CONDITION_NOT_MATCH));
    EXPECT_EQ(writer("file", opts), "create " + error(OPENDAL_CONDITION_NOT_MATCH));
    opendal_write_options_set_if_version_match(opts, nullptr);
    opendal_write_options_set_if_not_changed(opts, nullptr);
    EXPECT_EQ(write_with("file", opts), "ok");
    EXPECT_EQ(writer("file", opts), "create ok, write ok, write ok, close ok");
    opendal_write_options_free(opts);
}

TEST_F(OpendalWriteOptionsMemoryTest, ValidatesAndClearsChecksums)
{
    auto* opts = opendal_write_options_new();
    uint8_t digest[] = { 0, 1, 0, 2 };
    EXPECT_EQ(result(opendal_write_options_set_checksum(nullptr, "any", nullptr, 0)), "ok");
    EXPECT_EQ(result(opendal_write_options_set_checksum(opts, "crc32c", digest, sizeof(digest))), "ok");
    EXPECT_EQ(write_with("file", opts), error(OPENDAL_UNSUPPORTED));
    EXPECT_EQ(writer("file", opts), "create " + error(OPENDAL_UNSUPPORTED));

    for (auto name : { "any", "fast", "unknown", "md5" }) {
        EXPECT_EQ(result(opendal_write_options_set_checksum(opts, name, digest, sizeof(digest))), error(OPENDAL_CONFIG_INVALID));
    }
    EXPECT_EQ(result(opendal_write_options_set_checksum(opts, "crc32c", nullptr, 4)), error(OPENDAL_CONFIG_INVALID));
    EXPECT_EQ(result(opendal_write_options_set_checksum(opts, nullptr, digest, 4)), error(OPENDAL_CONFIG_INVALID));
    EXPECT_EQ(result(opendal_write_options_set_checksum(opts, "crc32c", digest, 0)), error(OPENDAL_CONFIG_INVALID));
    EXPECT_EQ(write_with("file", opts), error(OPENDAL_UNSUPPORTED));
    EXPECT_EQ(result(opendal_write_options_set_checksum(opts, nullptr, nullptr, 0)), "ok");
    EXPECT_EQ(write_with("file", opts), "ok");
    opendal_write_options_free(opts);
}

TEST_F(OpendalWriteOptionsMemoryTest, ExplicitExpiryRequiresSupport)
{
    opendal_write_options* opts = opendal_write_options_new();
    EXPECT_EQ(write_with("file", opts), "ok");
    for (uint64_t nanos : { 0, 1 }) {
        opendal_write_options_set_expires(opts, nanos);
        EXPECT_EQ(write_with("missing", opts), error(OPENDAL_UNSUPPORTED));
        EXPECT_EQ(writer("missing", opts), "create " + error(OPENDAL_UNSUPPORTED));
    }
    EXPECT_EQ(read("missing"), error(OPENDAL_NOT_FOUND));
    opendal_write_options_free(opts);
}

TEST_F(OpendalWriteOptionsMemoryTest, VersionConditionsCanBeCleared)
{
    for (auto set : { opendal_write_options_set_if_version_match,
             opendal_write_options_set_if_version_not_match }) {
        opendal_write_options* opts = opendal_write_options_new();
        for (const char* version : { "", "v1" }) {
            set(opts, version);
            EXPECT_EQ(write_with("file", opts), error(OPENDAL_UNSUPPORTED));
            EXPECT_EQ(writer("missing", opts), "create " + error(OPENDAL_UNSUPPORTED));
        }
        EXPECT_EQ(read("missing"), error(OPENDAL_NOT_FOUND));
        set(opts, nullptr);
        EXPECT_EQ(write_with("file", opts), "ok");
        EXPECT_EQ(writer("file", opts), "create ok, write ok, write ok, close ok");
        opendal_write_options_free(opts);
    }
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
    EXPECT_EQ(write_with("new", opts), error(OPENDAL_CONDITION_NOT_MATCH));
    opendal_write_options_free(opts);
}
