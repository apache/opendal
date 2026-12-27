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

#include <algorithm>
#include <array>
#include <cstring>

#include "gtest/gtest.h"
extern "C" {
#include "opendal.h"
}

TEST(OpendalOperatorFromUri, OptionsOverrideQuery)
{
    opendal_operator_options* opts = opendal_operator_options_new();
    opendal_operator_options_set(opts, "root", "/explicit/");
    opendal_operator* op = nullptr;
    opendal_error* err = opendal_operator_from_uri("memory:///?root=/query/", opts, &op);
    opendal_operator_options_free(opts);
    ASSERT_EQ(err, nullptr);
    ASSERT_NE(op, nullptr);

    opendal_operator_info* info = opendal_operator_info_new(op);
    char* root = opendal_operator_info_get_root(info);
    EXPECT_STREQ(root, "/explicit/");
    opendal_string_free(root);
    opendal_operator_info_free(info);
    opendal_operator_free(op);
}

TEST(OpendalOperatorFromUri, MalformedUri)
{
    opendal_operator* op = nullptr;
    opendal_error* err = opendal_operator_from_uri("memory://[", nullptr, &op);
    ASSERT_NE(err, nullptr);
    EXPECT_EQ(err->code, OPENDAL_CONFIG_INVALID);
    EXPECT_EQ(op, nullptr);
    opendal_error_free(err);
}

class OpendalOperatorInfoTest : public ::testing::Test {
protected:
    opendal_operator* p;
    opendal_operator_info* info;
    std::string root;
    std::string scheme;

    // set up a brand new operator
    void SetUp() override
    {
        this->root = std::string("/myroot/");
        this->scheme = std::string("memory");

        opendal_operator_options* options = opendal_operator_options_new();
        opendal_operator_options_set(options, "root", this->root.c_str());

        opendal_operator* op = nullptr;
        opendal_error* error = opendal_operator_new(this->scheme.c_str(), options, &op);
        EXPECT_EQ(error, nullptr);

        this->p = op;
        EXPECT_TRUE(this->p);

        this->info = opendal_operator_info_new(this->p);
        EXPECT_TRUE(this->info);

        opendal_operator_options_free(options);
    }

    void TearDown() override
    {
        opendal_operator_free(this->p);
        opendal_operator_info_free(this->info);
    }
};

// We test the capability set by **memory** service.
TEST_F(OpendalOperatorInfoTest, CapabilityTest)
{
    opendal_capability cap = {};
    ASSERT_EQ(opendal_operator_info_get_capability(this->info, &cap, sizeof(cap)), sizeof(cap));
    EXPECT_EQ(cap.struct_size, sizeof(cap));
    EXPECT_EQ(cap.reserved, 0u);
    EXPECT_EQ(cap.write_multi_min_size, 0u);
    EXPECT_EQ(cap.write_multi_max_size, 0u);
    EXPECT_EQ(cap.write_total_max_size, 0u);
    EXPECT_EQ(cap.copy_multi_min_size, 0u);
    EXPECT_EQ(cap.copy_multi_max_size, 0u);
    EXPECT_EQ(cap.delete_max_size, 0u);

    EXPECT_TRUE(opendal_capability_has(&cap, OPENDAL_CAP_READ));
    EXPECT_TRUE(opendal_capability_has(&cap, OPENDAL_CAP_STAT));
    EXPECT_TRUE(opendal_capability_has(&cap, OPENDAL_CAP_WRITE));
    EXPECT_TRUE(opendal_capability_has(&cap, OPENDAL_CAP_WRITE_CAN_EMPTY));
    EXPECT_TRUE(opendal_capability_has(&cap, OPENDAL_CAP_CREATE_DIR));
    EXPECT_TRUE(opendal_capability_has(&cap, OPENDAL_CAP_DELETE));
    EXPECT_TRUE(opendal_capability_has(&cap, OPENDAL_CAP_LIST));
    EXPECT_TRUE(opendal_capability_has(&cap, OPENDAL_CAP_LIST_WITH_RECURSIVE));
}

TEST_F(OpendalOperatorInfoTest, CapabilityLengthQueriesAndPrefixes)
{
    constexpr size_t required = sizeof(opendal_capability);
    EXPECT_EQ(opendal_operator_info_get_capability(this->info, nullptr, 0), required);
    EXPECT_EQ(opendal_operator_info_get_capability(this->info, nullptr, required), required);
    EXPECT_EQ(opendal_operator_info_get_capability(nullptr, nullptr, 0), 0u);

    std::array<unsigned char, required + 8> sentinel;
    sentinel.fill(0xa5);
    alignas(opendal_capability) auto buffer = sentinel;
    auto* cap = reinterpret_cast<opendal_capability*>(buffer.data());
    EXPECT_EQ(opendal_operator_info_get_capability(nullptr, cap, buffer.size()), 0u);
    EXPECT_EQ(buffer, sentinel);

    opendal_capability reference;
    ASSERT_EQ(opendal_operator_info_get_capability(this->info, &reference, required), required);
    for (size_t capacity : std::array<size_t, 11>{0, 1, 3, 4, 15, 16, 23, 24, 71, 72, buffer.size()}) {
        SCOPED_TRACE(capacity);
        buffer = sentinel;
        EXPECT_EQ(opendal_operator_info_get_capability(this->info, cap, capacity), required);
        const auto written = std::min(capacity, required);
        EXPECT_TRUE(std::equal(buffer.begin() + written, buffer.end(), sentinel.begin() + written));
        if (written < sizeof(reference.struct_size)) {
            EXPECT_TRUE(std::none_of(buffer.begin(), buffer.begin() + written,
                [](unsigned char byte) { return byte == 0xa5; }));
        } else {
            uint32_t prefix_size;
            std::memcpy(&prefix_size, buffer.data(), sizeof(prefix_size));
            EXPECT_EQ(prefix_size, written);
        }
        if (written > sizeof(reference.struct_size)) {
            const auto* bytes = reinterpret_cast<const unsigned char*>(&reference);
            EXPECT_EQ(std::memcmp(buffer.data() + sizeof(reference.struct_size),
                          bytes + sizeof(reference.struct_size), written - sizeof(reference.struct_size)),
                0);
        }
    }
}

TEST_F(OpendalOperatorInfoTest, Hints)
{
    EXPECT_EQ(opendal_operator_info_get_hints(nullptr), 0u);
    const uint64_t hints = opendal_operator_info_get_hints(this->info);
    EXPECT_FALSE(opendal_hints_has(hints, OPENDAL_HINT_SHARED));
}

TEST_F(OpendalOperatorInfoTest, InfoTest)
{
    char *scheme, *root;
    scheme = opendal_operator_info_get_scheme(this->info);
    root = opendal_operator_info_get_root(this->info);

    EXPECT_TRUE(!strcmp(scheme, this->scheme.c_str()));
    EXPECT_TRUE(!strcmp(root, this->root.c_str()));

    // remember to free the strings
    opendal_string_free(scheme);
    opendal_string_free(root);
}
