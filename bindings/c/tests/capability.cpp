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

#include <cstddef>
#include <cstdint>

#include "gtest/gtest.h"
#include "opendal.h"
#include "opendal.h"

namespace {

static_assert(sizeof(opendal_capability) == 72, "snapshot size");
static_assert(offsetof(opendal_capability, struct_size) == 0, "size offset");
static_assert(offsetof(opendal_capability, reserved) == 4, "reserved offset");
static_assert(offsetof(opendal_capability, flags[0]) == 8, "low flags offset");
static_assert(offsetof(opendal_capability, flags[1]) == 16, "high flags offset");
static_assert(offsetof(opendal_capability, write_multi_min_size) == 24, "write min offset");
static_assert(offsetof(opendal_capability, write_multi_max_size) == 32, "write max offset");
static_assert(offsetof(opendal_capability, write_total_max_size) == 40, "write total offset");
static_assert(offsetof(opendal_capability, copy_multi_min_size) == 48, "copy min offset");
static_assert(offsetof(opendal_capability, copy_multi_max_size) == 56, "copy max offset");
static_assert(offsetof(opendal_capability, delete_max_size) == 64, "delete max offset");

TEST(CapabilityTest, LibraryHandshake)
{
    EXPECT_EQ(opendal_c_abi_version(), 2u);
    EXPECT_EQ(opendal_c_capability_size(), sizeof(opendal_capability));
    const char* version = opendal_c_version();
    ASSERT_NE(version, nullptr);
    EXPECT_NE(*version, '\0');
    EXPECT_EQ(version, opendal_c_version());
}

TEST(CapabilityTest, FlagWordBoundaries)
{
    opendal_capability cap = {};
    cap.flags[0] = UINT64_C(1) << 63;
    cap.flags[1] = (UINT64_C(1) << 63) | 1;

    cap.struct_size = 15;
    EXPECT_FALSE(opendal_capability_has(&cap, 63));
    cap.struct_size = 16;
    EXPECT_TRUE(opendal_capability_has(&cap, 63));
    EXPECT_FALSE(opendal_capability_has(&cap, 64));
    cap.struct_size = 23;
    EXPECT_FALSE(opendal_capability_has(&cap, 64));
    EXPECT_FALSE(opendal_capability_has(&cap, 127));
    cap.struct_size = 24;
    EXPECT_TRUE(opendal_capability_has(&cap, 64));
    EXPECT_TRUE(opendal_capability_has(&cap, 127));
    EXPECT_FALSE(opendal_capability_has(&cap, 65));
    EXPECT_FALSE(opendal_capability_has(&cap, 128));
    EXPECT_FALSE(opendal_capability_has(nullptr, 63));
}

TEST(CapabilityTest, HintsWordBoundaries)
{
    const uint64_t hints = UINT64_C(1) << 63;
    EXPECT_TRUE(opendal_hints_has(hints, 63));
    EXPECT_FALSE(opendal_hints_has(hints, 62));
    EXPECT_FALSE(opendal_hints_has(hints, 64));
}

} // namespace
