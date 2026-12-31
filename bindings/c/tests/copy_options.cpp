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
#include <cstdlib>
#include <string>
#include <type_traits>
#include <unistd.h>

extern "C" {
#include "opendal.h"
}

#define ASSERT_SIGNATURE(fn, type) \
    static_assert(std::is_same<decltype(&fn), type>::value, #fn " changed its signature")

ASSERT_SIGNATURE(opendal_copy_options_new, struct opendal_copy_options* (*)(void));
ASSERT_SIGNATURE(opendal_copy_options_free, void (*)(struct opendal_copy_options*));
ASSERT_SIGNATURE(opendal_copy_options_set_if_not_exists,
    void (*)(struct opendal_copy_options*, bool));
ASSERT_SIGNATURE(opendal_copy_options_set_if_none_match,
    void (*)(struct opendal_copy_options*, const char*));
ASSERT_SIGNATURE(opendal_copy_options_set_if_version_match,
    void (*)(struct opendal_copy_options*, const char*));
ASSERT_SIGNATURE(opendal_copy_options_set_if_version_not_match,
    void (*)(struct opendal_copy_options*, const char*));
ASSERT_SIGNATURE(opendal_copy_options_set_if_not_changed,
    void (*)(struct opendal_copy_options*, const struct opendal_metadata*));
ASSERT_SIGNATURE(opendal_copy_options_set_content_type,
    void (*)(struct opendal_copy_options*, const char*));
ASSERT_SIGNATURE(opendal_copy_options_set_content_language,
    void (*)(struct opendal_copy_options*, const char*));
ASSERT_SIGNATURE(opendal_copy_options_set_content_disposition,
    void (*)(struct opendal_copy_options*, const char*));
ASSERT_SIGNATURE(opendal_copy_options_set_content_encoding,
    void (*)(struct opendal_copy_options*, const char*));
ASSERT_SIGNATURE(opendal_copy_options_set_cache_control,
    void (*)(struct opendal_copy_options*, const char*));
ASSERT_SIGNATURE(opendal_copy_options_set_user_metadata,
    void (*)(struct opendal_copy_options*, const struct opendal_write_user_metadata_pair*, uintptr_t));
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
ASSERT_SIGNATURE(opendal_copy_options_set_replace_metadata,
    void (*)(struct opendal_copy_options*, bool));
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

TEST(OpendalCopyOptionsTest, NullPointerGuards)
{
    opendal_copy_options_set_if_not_exists(nullptr, true);
    opendal_copy_options_set_if_none_match(nullptr, "value");
    opendal_copy_options_set_if_version_match(nullptr, "value");
    opendal_copy_options_set_if_version_not_match(nullptr, "value");
    opendal_copy_options_set_if_not_changed(nullptr, nullptr);
    opendal_copy_options_set_content_type(nullptr, "value");
    opendal_copy_options_set_content_language(nullptr, "value");
    opendal_copy_options_set_content_disposition(nullptr, "value");
    opendal_copy_options_set_content_encoding(nullptr, "value");
    opendal_copy_options_set_cache_control(nullptr, "value");
    opendal_copy_options_set_user_metadata(nullptr, nullptr, 0);
    opendal_copy_options_set_if_match(nullptr, "value");
    opendal_copy_options_set_source_content_length_hint(nullptr, 1);
    opendal_copy_options_set_chunk(nullptr, 1);
    opendal_copy_options_set_replace_metadata(nullptr, true);
    opendal_copy_options_free(nullptr);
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

TEST_F(OpendalCopyOptionsFsTest, IfNotChangedCopiesDestinationMetadata)
{
    uint8_t original[] = "old";
    opendal_bytes data = { .data = original, .len = 3 };
    ASSERT_EQ(result(opendal_operator_write(p, "dest", &data)), "ok");
    opendal_metadata* meta = nullptr;
    ASSERT_EQ(result(opendal_operator_stat(p, "dest", &meta)), "ok");
    opendal_copy_options* opts = opendal_copy_options_new();
    opendal_copy_options_set_if_not_changed(opts, meta);
    opendal_metadata_free(meta);

    // fs stat returns neither a version nor an ETag.
    EXPECT_EQ(copy_with("file", "dest", opts), error(OPENDAL_CONFIG_INVALID));
    EXPECT_EQ(copier("file", "dest", opts), "create " + error(OPENDAL_CONFIG_INVALID));

    meta = opendal_metadata_new_for_condition(nullptr, "\"old\"");
    ASSERT_NE(meta, nullptr);
    opendal_copy_options_set_if_not_changed(opts, meta);
    opendal_metadata_free(meta);
    EXPECT_EQ(copy_with("file", "dest", opts), error(OPENDAL_UNSUPPORTED));
    opendal_copy_options_set_if_match(opts, "\"other\"");
    EXPECT_EQ(copy_with("file", "dest", opts), error(OPENDAL_CONDITION_NOT_MATCH));
    EXPECT_EQ(copier("file", "dest", opts), "create " + error(OPENDAL_CONDITION_NOT_MATCH));
    EXPECT_EQ(read("dest"), "old");

    opendal_copy_options_set_if_not_changed(opts, nullptr);
    EXPECT_EQ(copy_with("file", "dest", opts), error(OPENDAL_UNSUPPORTED));
    opendal_copy_options_set_if_match(opts, nullptr);
    EXPECT_EQ(copy_with("file", "dest", opts), "ok");
    EXPECT_EQ(read("dest"), "0123456789");
    opendal_copy_options_free(opts);
}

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
    // Reuse the handle to overwrite the destination.
    EXPECT_EQ(copy_with("file", "copied", opts), "ok");
    EXPECT_EQ(read("copied"), "0123456789");
    opendal_copy_options_free(opts);
}

// `fs` advertises none of if_not_exists, if_match, source_version, and replace_metadata, so
// each fails the copy and the copier creation before storage is accessed,
// even for a missing source.
TEST_F(OpendalCopyOptionsFsTest, UnsupportedOptionsFailFirst)
{
    for (int option = 0; option < 4; option++) {
        opendal_copy_options* opts = opendal_copy_options_new();
        if (option == 0) {
            opendal_copy_options_set_if_not_exists(opts, true);
        } else if (option == 1) {
            opendal_copy_options_set_if_match(opts, "\"x\"");
        } else if (option == 2) {
            opendal_copy_options_set_source_version(opts, "v1");
        } else {
            opendal_copy_options_set_replace_metadata(opts, true);
        }
        for (const char* src : { "file", "missing" }) {
            EXPECT_EQ(copy_with(src, "dest", opts), error(OPENDAL_UNSUPPORTED)) << option << src;
            EXPECT_EQ(copier(src, "dest", opts), "create " + error(OPENDAL_UNSUPPORTED))
                << option << src;
        }
        opendal_copy_options_free(opts);
    }
    EXPECT_EQ(read("dest"), error(OPENDAL_NOT_FOUND));
}

TEST_F(OpendalCopyOptionsFsTest, UnsupportedDestinationConditions)
{
    for (auto set : {
        opendal_copy_options_set_if_none_match,
        opendal_copy_options_set_if_version_match,
        opendal_copy_options_set_if_version_not_match,
    }) {
        opendal_copy_options* opts = opendal_copy_options_new();
        set(opts, "value");
        EXPECT_EQ(copy_with("file", "dest", opts), error(OPENDAL_UNSUPPORTED));
        EXPECT_EQ(copier("file", "dest", opts), "create " + error(OPENDAL_UNSUPPORTED));
        opendal_copy_options_free(opts);
    }
    EXPECT_EQ(read("dest"), error(OPENDAL_NOT_FOUND));
}

TEST_F(OpendalCopyOptionsFsTest, HeadersRequireMetadataReplacement)
{
    for (auto set : {
        opendal_copy_options_set_content_type,
        opendal_copy_options_set_content_language,
        opendal_copy_options_set_content_disposition,
        opendal_copy_options_set_content_encoding,
        opendal_copy_options_set_cache_control,
    }) {
        for (const char* value : { "value", "" }) {
            opendal_copy_options* opts = opendal_copy_options_new();
            set(opts, value);
            EXPECT_EQ(copy_with("file", "dest", opts), error(OPENDAL_CONFIG_INVALID));
            EXPECT_EQ(copier("file", "dest", opts), "create " + error(OPENDAL_CONFIG_INVALID));
            set(opts, nullptr);
            EXPECT_EQ(copy_with("file", "copied", opts), "ok");
            opendal_copy_options_free(opts);
        }
    }
    EXPECT_EQ(read("dest"), error(OPENDAL_NOT_FOUND));
}

TEST_F(OpendalCopyOptionsFsTest, UserMetadataRequiresReplacementEvenWhenEmpty)
{
    opendal_copy_options* opts = opendal_copy_options_new();
    const opendal_write_user_metadata_pair pair = { "channel", "stable" };
    for (uintptr_t len : { 1, 0 }) {
        opendal_copy_options_set_user_metadata(opts, &pair, len);
        EXPECT_EQ(copy_with("file", "dest", opts), error(OPENDAL_CONFIG_INVALID));
        EXPECT_EQ(copier("file", "dest", opts), "create " + error(OPENDAL_CONFIG_INVALID));
    }
    opendal_copy_options_set_user_metadata(opts, nullptr, 0);
    EXPECT_EQ(copy_with("file", "dest", opts), "ok");
    opendal_copy_options_free(opts);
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
