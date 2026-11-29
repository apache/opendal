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
extern "C" {
#include "opendal.h"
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
    EXPECT_TRUE(opendal_operator_info_capability_read(this->info));
    EXPECT_TRUE(opendal_operator_info_capability_stat(this->info));
    EXPECT_TRUE(opendal_operator_info_capability_write(this->info));
    EXPECT_TRUE(opendal_operator_info_capability_write_can_empty(this->info));
    EXPECT_TRUE(opendal_operator_info_capability_create_dir(this->info));
    EXPECT_TRUE(opendal_operator_info_capability_delete(this->info));
    EXPECT_TRUE(opendal_operator_info_capability_list(this->info));
    EXPECT_TRUE(opendal_operator_info_capability_list_with_recursive(this->info));
    EXPECT_FALSE(opendal_operator_info_capability_presign(this->info));
    // Memory defines no write size limits, which reads as zero.
    EXPECT_EQ(opendal_operator_info_capability_write_multi_max_size(this->info), 0u);
    EXPECT_EQ(opendal_operator_info_capability_write_total_max_size(this->info), 0u);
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
