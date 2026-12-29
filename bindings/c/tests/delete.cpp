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

ASSERT_SIGNATURE(opendal_delete_options_new, struct opendal_delete_options* (*)(void));
ASSERT_SIGNATURE(opendal_delete_options_set_if_match,
    void (*)(struct opendal_delete_options*, const char*));
ASSERT_SIGNATURE(opendal_delete_options_set_if_none_match,
    void (*)(struct opendal_delete_options*, const char*));
ASSERT_SIGNATURE(opendal_delete_options_set_if_not_changed,
    void (*)(struct opendal_delete_options*, const struct opendal_metadata*));
ASSERT_SIGNATURE(opendal_delete_options_set_if_version_match,
    void (*)(struct opendal_delete_options*, const char*));
ASSERT_SIGNATURE(opendal_delete_options_set_if_version_not_match,
    void (*)(struct opendal_delete_options*, const char*));
ASSERT_SIGNATURE(opendal_delete_options_set_version,
    void (*)(struct opendal_delete_options*, const char*));
ASSERT_SIGNATURE(opendal_delete_options_set_recursive,
    void (*)(struct opendal_delete_options*, bool));
ASSERT_SIGNATURE(opendal_delete_options_free, void (*)(struct opendal_delete_options*));

ASSERT_SIGNATURE(opendal_operator_deleter,
    opendal_error* (*)(const opendal_operator*, opendal_deleter**));
ASSERT_SIGNATURE(opendal_operator_deleter_with_cancel,
    opendal_error* (*)(const opendal_operator*, const opendal_cancel_token*, opendal_deleter**));
ASSERT_SIGNATURE(opendal_operator_deleter_with_options,
    opendal_error* (*)(const opendal_operator*, const opendal_deleter_options*, const opendal_cancel_token*, opendal_deleter**));
ASSERT_SIGNATURE(opendal_deleter_options_new, opendal_deleter_options* (*)(void));
ASSERT_SIGNATURE(opendal_deleter_options_set_concurrent, void (*)(opendal_deleter_options*, uintptr_t));
ASSERT_SIGNATURE(opendal_deleter_options_free, void (*)(opendal_deleter_options*));

TEST(OpendalDeleteOptionsTest, NullPointerGuards)
{
    opendal_delete_options_set_if_not_changed(nullptr, nullptr);
    opendal_deleter_options_set_concurrent(nullptr, 4);
    opendal_deleter_options_free(nullptr);
    opendal_delete_options_set_if_match(nullptr, "value");
    opendal_delete_options_set_if_none_match(nullptr, "value");
    opendal_delete_options_set_if_version_match(nullptr, "value");
    opendal_delete_options_set_if_version_not_match(nullptr, "value");
    opendal_delete_options_set_version(nullptr, "value");
    opendal_delete_options_set_recursive(nullptr, true);
}

class OpendalDeleteOptionsMemoryTest : public ::testing::Test {
protected:
    const opendal_operator* p;

    void SetUp() override
    {
        opendal_operator_options* options = opendal_operator_options_new();
        opendal_operator_options_set(options, "root", "/delete-options");
        opendal_operator* op = nullptr;
        ASSERT_EQ(opendal_operator_new("memory", options, &op), nullptr);
        opendal_operator_options_free(options);
        this->p = op;
    }

    void TearDown() override { opendal_operator_free(this->p); }

    void write(const char* path)
    {
        uint8_t content[] = "hello";
        opendal_bytes data = {
            .data = content,
            .len = 5,
        };
        ASSERT_EQ(opendal_operator_write(this->p, path, &data), nullptr);
    }

    bool exists(const char* path)
    {
        bool exists = false;
        opendal_error* err = opendal_operator_exists(this->p, path, &exists);
        EXPECT_EQ(err, nullptr);
        if (err != nullptr) {
            opendal_error_free(err);
        }
        return exists;
    }

    // The error code of deleting `path` with `opts`, or -1 on success.
    int delete_code(const char* path, const opendal_delete_options* opts)
    {
        opendal_error* err = opendal_operator_delete_with(this->p, path, opts);
        if (err == nullptr) {
            return -1;
        }
        int code = err->code;
        opendal_error_free(err);
        return code;
    }
};

TEST_F(OpendalDeleteOptionsMemoryTest, DeleterWithConcurrent)
{
    const char* paths[] = { "first", "second" };
    for (auto path : paths) {
        write(path);
    }
    auto opts = opendal_deleter_options_new();
    opendal_deleter_options_set_concurrent(opts, 2);
    opendal_deleter* deleter = nullptr;
    auto err = opendal_operator_deleter_with_options(p, opts, nullptr, &deleter);
    opendal_deleter_options_free(opts);
    ASSERT_EQ(err, nullptr);
    ASSERT_NE(deleter, nullptr);
    EXPECT_EQ(opendal_deleter_delete_many(deleter, paths, 2), nullptr);
    EXPECT_EQ(opendal_deleter_flush(deleter), nullptr);
    opendal_deleter_free(deleter);
    for (auto path : paths) {
        EXPECT_FALSE(exists(path));
    }
}

// Memory lacks OPENDAL_CAP_DELETE_WITH_VERSION, so a version fails
// whether or not the file exists, and leaves the file alone.
TEST_F(OpendalDeleteOptionsMemoryTest, DeleteWithVersion)
{
    write("file");
    opendal_delete_options* opts = opendal_delete_options_new();
    opendal_delete_options_set_version(opts, "v1");
    EXPECT_EQ(delete_code("file", opts), OPENDAL_UNSUPPORTED);
    EXPECT_EQ(delete_code("missing", opts), OPENDAL_UNSUPPORTED);
    EXPECT_TRUE(exists("file"));
    opendal_delete_options_set_version(opts, nullptr);
    EXPECT_EQ(delete_code("file", opts), -1);
    EXPECT_FALSE(exists("file"));
    opendal_delete_options_free(opts);
}

TEST_F(OpendalDeleteOptionsMemoryTest, ETagAndVersionConditions)
{
    for (auto set : {
        opendal_delete_options_set_if_match,
        opendal_delete_options_set_if_none_match,
        opendal_delete_options_set_if_version_match,
        opendal_delete_options_set_if_version_not_match,
    }) {
        write("file");
        opendal_delete_options* opts = opendal_delete_options_new();
        set(opts, "v1");
        EXPECT_EQ(delete_code("file", opts), OPENDAL_UNSUPPORTED);
        EXPECT_EQ(delete_code("missing", opts), OPENDAL_UNSUPPORTED);
        EXPECT_TRUE(exists("file"));
        set(opts, nullptr);
        EXPECT_EQ(delete_code("file", opts), -1);
        EXPECT_FALSE(exists("file"));
        opendal_delete_options_free(opts);
    }
}

TEST_F(OpendalDeleteOptionsMemoryTest, IfNotChangedCopiesAndClearsMetadata)
{
    write("file");
    opendal_metadata* meta = nullptr;
    ASSERT_EQ(opendal_operator_stat(p, "file", &meta), nullptr);
    opendal_delete_options* opts = opendal_delete_options_new();
    opendal_delete_options_set_if_not_changed(opts, meta);
    opendal_metadata_free(meta);
    // Memory returns neither a version nor an ETag.
    EXPECT_EQ(delete_code("file", opts), OPENDAL_CONFIG_INVALID);

    meta = opendal_metadata_new_for_condition(nullptr, "\"original\"");
    ASSERT_NE(meta, nullptr);
    opendal_delete_options_set_if_not_changed(opts, meta);
    opendal_metadata_free(meta);
    opendal_delete_options_set_if_match(opts, "\"other\"");
    EXPECT_EQ(delete_code("file", opts), OPENDAL_CONDITION_NOT_MATCH);
    opendal_delete_options_set_if_match(opts, nullptr);
    EXPECT_EQ(delete_code("file", opts), OPENDAL_UNSUPPORTED);
    EXPECT_TRUE(exists("file"));

    opendal_delete_options_set_if_not_changed(opts, nullptr);
    EXPECT_EQ(delete_code("file", opts), -1);
    EXPECT_FALSE(exists("file"));
    opendal_delete_options_free(opts);
}

// Deleting a missing path succeeds with no options and with recursive.
TEST_F(OpendalDeleteOptionsMemoryTest, DeleteMissingPath)
{
    EXPECT_EQ(delete_code("missing", nullptr), -1);
    opendal_delete_options* opts = opendal_delete_options_new();
    EXPECT_EQ(delete_code("missing", opts), -1);
    opendal_delete_options_set_recursive(opts, true);
    EXPECT_EQ(delete_code("missing", opts), -1);
    EXPECT_EQ(delete_code("missing/", opts), -1);
    opendal_delete_options_free(opts);
}

TEST_F(OpendalDeleteOptionsMemoryTest, DeleteRecursive)
{
    for (const char* path : { "a/x", "a/sub/y", "ab/z" }) {
        write(path);
    }
    opendal_delete_options* opts = opendal_delete_options_new();

    // Not recursive: a directory's children stay. Memory fails to delete a
    // directory that has children.
    EXPECT_EQ(delete_code("a/", opts), OPENDAL_UNEXPECTED);
    EXPECT_TRUE(exists("a/x"));
    EXPECT_TRUE(exists("a/sub/y"));

    // A trailing slash scopes the delete to the directory.
    opendal_delete_options_set_recursive(opts, true);
    EXPECT_EQ(delete_code("a/", opts), -1);
    EXPECT_FALSE(exists("a/x"));
    EXPECT_FALSE(exists("a/sub/y"));
    EXPECT_TRUE(exists("ab/z"));

    // The bare path also removes the exact object, preserving siblings.
    write("a");
    write("a/x");
    EXPECT_EQ(delete_code("a", opts), -1);
    EXPECT_FALSE(exists("a"));
    EXPECT_FALSE(exists("a/x"));
    EXPECT_TRUE(exists("ab/z"));
    opendal_delete_options_free(opts);
}
