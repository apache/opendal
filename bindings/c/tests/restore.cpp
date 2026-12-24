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
#include <type_traits>

extern "C" {
#include "opendal.h"
}

#define ASSERT_SIGNATURE(fn, type) \
    static_assert(std::is_same<decltype(&fn), type>::value, #fn " changed its signature")

ASSERT_SIGNATURE(opendal_restore_options_new, opendal_restore_options* (*)(void));
ASSERT_SIGNATURE(opendal_restore_options_set_version, void (*)(opendal_restore_options*, const char*));
ASSERT_SIGNATURE(opendal_restore_options_set_if_not_exists, void (*)(opendal_restore_options*, bool));
ASSERT_SIGNATURE(opendal_restore_options_free, void (*)(opendal_restore_options*));
ASSERT_SIGNATURE(opendal_operator_restore, opendal_error* (*)(const opendal_operator*, const char*));
ASSERT_SIGNATURE(opendal_operator_restore_with,
    opendal_error* (*)(const opendal_operator*, const char*, const opendal_restore_options*));
ASSERT_SIGNATURE(opendal_operator_restore_with_cancel,
    opendal_error* (*)(const opendal_operator*, const char*, const opendal_restore_options*,
        const opendal_cancel_token*));

TEST(OpendalRestoreTest, ValidateOptionsBeforeCheckingSupport)
{
    opendal_operator* op = nullptr;
    ASSERT_EQ(opendal_operator_new("memory", nullptr, &op), nullptr);
    auto expect_error = [](opendal_error* err, opendal_code code) {
        ASSERT_NE(err, nullptr);
        EXPECT_EQ(err->code, code);
        opendal_error_free(err);
    };

    expect_error(opendal_operator_restore(op, "file"), OPENDAL_UNSUPPORTED);
    expect_error(opendal_operator_restore_with(op, "file", nullptr), OPENDAL_UNSUPPORTED);

    auto* opts = opendal_restore_options_new();
    opendal_restore_options_set_if_not_exists(opts, true);
    expect_error(opendal_operator_restore_with(op, "file", opts), OPENDAL_CONFIG_INVALID);
    opendal_restore_options_set_version(opts, "v1");
    expect_error(opendal_operator_restore_with_cancel(op, "file", opts, nullptr), OPENDAL_UNSUPPORTED);
    opendal_restore_options_set_version(opts, nullptr);
    expect_error(opendal_operator_restore_with_cancel(op, "file", opts, nullptr), OPENDAL_CONFIG_INVALID);
    opendal_restore_options_free(opts);
    opendal_operator_free(op);
}
