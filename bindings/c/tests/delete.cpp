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

// opendal_delete_options as released before options.rs was generated from
// core. Its members are C ABI, so the generator must keep their order, types,
// and offsets, and these functions with these exact prototypes.
#define ASSERT_SIGNATURE(fn, type) \
    static_assert(std::is_same<decltype(&fn), type>::value, #fn " changed its signature")
#define ASSERT_MEMBER_TYPE(member, type)                                               \
    static_assert(std::is_same<decltype(opendal_delete_options::member), type>::value, \
        "opendal_delete_options." #member " changed its type")

ASSERT_MEMBER_TYPE(version, char*);
ASSERT_MEMBER_TYPE(recursive, bool);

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

// Exactly the two members above: a third member, even one that fits into the
// trailing padding, fails here.
static_assert(decltype(brace_initializable<opendal_delete_options, any_member, any_member>(0))::value,
    "opendal_delete_options lost a member");
static_assert(!decltype(brace_initializable<opendal_delete_options,
                  any_member, any_member, any_member>(0))::value,
    "opendal_delete_options gained a member");

#if UINTPTR_MAX == UINT64_MAX
static_assert(sizeof(opendal_delete_options) == 16, "opendal_delete_options changed its size");
static_assert(offsetof(opendal_delete_options, version) == 0, "version moved");
static_assert(offsetof(opendal_delete_options, recursive) == 8, "recursive moved");
#endif

ASSERT_SIGNATURE(opendal_delete_options_new, struct opendal_delete_options* (*)(void));
ASSERT_SIGNATURE(opendal_delete_options_set_version,
    void (*)(struct opendal_delete_options*, const char*));
ASSERT_SIGNATURE(opendal_delete_options_set_recursive,
    void (*)(struct opendal_delete_options*, bool));
ASSERT_SIGNATURE(opendal_delete_options_free, void (*)(struct opendal_delete_options*));

// The version setter stores its own copy, which `_free` releases: the build
// runs these tests under AddressSanitizer, whose leak check fails on a copy
// that `_free` keeps.
TEST(OpendalDeleteOptionsTest, SettersStoreValues)
{
    char version[] = "v1";
    opendal_delete_options_set_version(nullptr, version);
    opendal_delete_options_set_recursive(nullptr, true);

    opendal_delete_options* opts = opendal_delete_options_new();
    ASSERT_NE(opts, nullptr);
    EXPECT_EQ(opts->version, nullptr);
    EXPECT_FALSE(opts->recursive);

    opendal_delete_options_set_version(opts, version);
    ASSERT_NE(opts->version, nullptr);
    EXPECT_NE(opts->version, version);
    version[0] = 'x';
    EXPECT_STREQ(opts->version, "v1");

    opendal_delete_options_set_recursive(opts, true);
    EXPECT_TRUE(opts->recursive);
    opendal_delete_options_set_recursive(opts, false);
    EXPECT_FALSE(opts->recursive);

    opendal_delete_options_set_version(opts, nullptr);
    EXPECT_EQ(opts->version, nullptr);
    opendal_delete_options_set_version(opts, "v2");
    opendal_delete_options_free(opts);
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

// Memory lacks opendal_capability.delete_with_version, so a version fails
// whether or not the file exists, and leaves the file alone.
TEST_F(OpendalDeleteOptionsMemoryTest, DeleteWithVersion)
{
    write("file");
    opendal_delete_options* opts = opendal_delete_options_new();
    opendal_delete_options_set_version(opts, "v1");
    EXPECT_EQ(delete_code("file", opts), OPENDAL_UNSUPPORTED);
    EXPECT_EQ(delete_code("missing", opts), OPENDAL_UNSUPPORTED);
    EXPECT_TRUE(exists("file"));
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

    // On memory, "a" also matches entries under "ab/".
    write("a/x");
    EXPECT_EQ(delete_code("a", opts), -1);
    EXPECT_FALSE(exists("a/x"));
    EXPECT_FALSE(exists("ab/z"));
    opendal_delete_options_free(opts);
}
