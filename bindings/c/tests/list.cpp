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

#include "common.hpp"
#include "gtest/gtest.h"
#include <cstdint>
#include <cstring>
#include <memory>
#include <set>
#include <type_traits>

extern "C" {
#include "opendal.h"
}

#define ASSERT_SIGNATURE(fn, type) \
    static_assert(std::is_same<decltype(&fn), type>::value, #fn " changed its signature")

ASSERT_SIGNATURE(opendal_list_options_new, struct opendal_list_options* (*)(void));
ASSERT_SIGNATURE(opendal_list_options_set_recursive, void (*)(struct opendal_list_options*, bool));
ASSERT_SIGNATURE(opendal_list_options_set_limit, void (*)(struct opendal_list_options*, uintptr_t));
ASSERT_SIGNATURE(opendal_list_options_set_start_after,
    void (*)(struct opendal_list_options*, const char*));
ASSERT_SIGNATURE(opendal_list_options_set_versions, void (*)(struct opendal_list_options*, bool));
ASSERT_SIGNATURE(opendal_list_options_set_deleted, void (*)(struct opendal_list_options*, bool));
ASSERT_SIGNATURE(opendal_list_options_set_glob, void (*)(struct opendal_list_options*, const char*));
ASSERT_SIGNATURE(opendal_list_options_free, void (*)(struct opendal_list_options*));

class OpendalListTest : public ::testing::Test {
protected:
    const opendal_operator* p;

    // set up a brand new operator
    void SetUp() override
    {
        opendal_operator_options* options = opendal_operator_options_new();
        opendal_operator_options_set(options, "root", "/myroot");

        opendal_operator* op = nullptr;
        opendal_error* error = opendal_operator_new("memory", options, &op);
        EXPECT_EQ(error, nullptr);

        this->p = op;
        EXPECT_TRUE(this->p);

        opendal_operator_options_free(options);
    }

    void TearDown() override { opendal_operator_free(this->p); }
};

// Basic use case of list
TEST_F(OpendalListTest, ListDirTest)
{
    std::string dname = "some_random_dir_name_152312";
    std::string fname = "some_random_file_name_21389";

    // 4 MiB of random bytes
    uintptr_t nbytes = 4 * 1024 * 1024;
    auto rand = generateRandomBytes(4 * 1024 * 1024);
    auto random_bytes = reinterpret_cast<uint8_t*>(rand.data());

    std::string path = dname + "/" + fname;
    opendal_bytes data = {
        .data = random_bytes,
        .len = nbytes,
    };

    // write must succeed
    EXPECT_EQ(opendal_operator_write(this->p, path.c_str(), &data),
        nullptr);

    // list must succeed since the write succeeded
    opendal_lister* lister = nullptr;
    opendal_error* err = opendal_operator_list(this->p, (dname + "/").c_str(), &lister);
    EXPECT_EQ(err, nullptr);
    ASSERT_NE(lister, nullptr);

    // start checking the lister's result
    bool found = false;

    opendal_entry* entry = nullptr;
    err = opendal_lister_next(lister, &entry);
    EXPECT_EQ(err, nullptr);
    while (entry) {
        char* de_path = opendal_entry_path(entry);

        // stat must succeed
        opendal_metadata* meta = nullptr;
        err = opendal_operator_stat(this->p, de_path, &meta);
        EXPECT_EQ(err, nullptr);
        ASSERT_NE(meta, nullptr);

        if (!strcmp(de_path, path.c_str())) {
            found = true;

            // the path we found has to be a file, and the length must be coherent
            EXPECT_TRUE(opendal_metadata_is_file(meta));
            EXPECT_EQ(opendal_metadata_content_length(meta), nbytes);
        }

        opendal_string_free(de_path);
        opendal_metadata_free(meta);
        opendal_entry_free(entry);

        err = opendal_lister_next(lister, &entry);
        EXPECT_EQ(err, nullptr);
    }

    // we must have found the file we wrote
    EXPECT_TRUE(found);

    // delete
    EXPECT_EQ(opendal_operator_delete(this->p, path.c_str()),
        nullptr);

    opendal_lister_free(lister);
}

TEST_F(OpendalListTest, ReuseAfterReleasingMarker)
{
    uint8_t byte = 1;
    opendal_bytes data = { .data = &byte, .len = 1 };
    ASSERT_EQ(opendal_operator_write(this->p, "dir/a", &data), nullptr);
    ASSERT_EQ(opendal_operator_write(this->p, "dir/b", &data), nullptr);

    auto marker = std::make_unique<char[]>(sizeof("dir/a"));
    std::strcpy(marker.get(), "dir/a");
    opendal_list_options* opts = opendal_list_options_new();
    opendal_list_options_set_start_after(nullptr, marker.get());
    opendal_list_options_free(nullptr);
    opendal_list_options_set_start_after(opts, marker.get());
    marker.reset();

    opendal_lister* after_marker = nullptr;
    ASSERT_EQ(opendal_operator_list_with(this->p, "dir/", opts, &after_marker), nullptr);
    opendal_list_options_set_start_after(opts, nullptr);
    opendal_lister* from_start = nullptr;
    ASSERT_EQ(opendal_operator_list_with(this->p, "dir/", opts, &from_start), nullptr);
    opendal_list_options_free(opts);

    for (auto lister : { after_marker, from_start }) {
        opendal_entry* entry = nullptr;
        ASSERT_EQ(opendal_lister_next(lister, &entry), nullptr);
        ASSERT_NE(entry, nullptr);
        char* path = opendal_entry_path(entry);
        EXPECT_STREQ(path, lister == after_marker ? "dir/b" : "dir/a");
        opendal_string_free(path);
        opendal_entry_free(entry);
        opendal_lister_free(lister);
    }
}

TEST_F(OpendalListTest, GlobFiltersNestedEntriesAndCanBeCleared)
{
    uint8_t byte = 1;
    opendal_bytes data = { .data = &byte, .len = 1 };
    for (auto path : { "dir/a.txt", "dir/b.log", "dir/sub/c.txt" }) {
        ASSERT_EQ(opendal_operator_write(this->p, path, &data), nullptr);
    }

    opendal_list_options* opts = opendal_list_options_new();
    auto check_paths = [&](const std::multiset<std::string>& expected) {
        opendal_lister* lister = nullptr;
        ASSERT_EQ(opendal_operator_list_with(this->p, "dir/", opts, &lister), nullptr);
        ASSERT_NE(lister, nullptr);
        std::multiset<std::string> paths;
        while (true) {
            opendal_entry* entry = nullptr;
            ASSERT_EQ(opendal_lister_next(lister, &entry), nullptr);
            if (!entry)
                break;
            char* path = opendal_entry_path(entry);
            paths.emplace(path);
            opendal_string_free(path);
            opendal_entry_free(entry);
        }
        opendal_lister_free(lister);
        EXPECT_EQ(paths, expected);
    };

    check_paths({ "dir/a.txt", "dir/b.log", "dir/sub/" });
    char pattern[] = "**/*.txt";
    opendal_list_options_set_glob(opts, pattern);
    pattern[0] = '\0'; // The setter owns a copy.
    check_paths({ "dir/a.txt", "dir/sub/c.txt" });
    opendal_list_options_set_glob(opts, nullptr);
    check_paths({ "dir/a.txt", "dir/b.log", "dir/sub/" });
    opendal_list_options_free(opts);
}

TEST_F(OpendalListTest, InvalidGlob)
{
    for (auto pattern : { "", "[" }) {
        opendal_list_options* opts = opendal_list_options_new();
        opendal_list_options_set_glob(opts, pattern);
        opendal_lister* lister = reinterpret_cast<opendal_lister*>(0x1);
        opendal_error* err = opendal_operator_list_with(this->p, "dir/", opts, &lister);
        opendal_list_options_free(opts);
        ASSERT_NE(err, nullptr);
        EXPECT_EQ(err->code, OPENDAL_CONFIG_INVALID);
        EXPECT_EQ(lister, nullptr);
        opendal_error_free(err);
    }
}

TEST_F(OpendalListTest, ListNotExistDirTest)
{
    opendal_lister* lister = nullptr;
    ASSERT_EQ(opendal_operator_list(this->p, "missing/", &lister), nullptr);
    ASSERT_NE(lister, nullptr);

    opendal_entry* entry = reinterpret_cast<opendal_entry*>(0x1);
    EXPECT_EQ(opendal_lister_next(lister, &entry), nullptr);
    EXPECT_EQ(entry, nullptr);
    opendal_lister_free(lister);
}
