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
#include <filesystem>
#include <type_traits>
#include <utility>
#include <vector>

#include "gtest/gtest.h"
#include "opendal.hpp"

namespace {

// Positional aggregate initialization must keep the meaning it had before
// `opendal::Capability` was generated: the historical members come first, in
// their original order.
TEST(CapabilityTest, PositionalInitializerKeepsHistoricalOrder) {
  opendal::Capability caps{false, false, false, true};
  EXPECT_FALSE(caps.stat);
  EXPECT_FALSE(caps.stat_with_if_match);
  EXPECT_FALSE(caps.stat_with_if_none_match);
  EXPECT_TRUE(caps.read);
  EXPECT_FALSE(caps.stat_with_if_version_match);
}

constexpr std::size_t kFrozenMembers = 80;

// Reads every public member of `opendal::Capability` in its released
// declaration order. New members are only appended after these.
std::vector<std::uint64_t> FrozenMembers(const opendal::Capability& c) {
  return {c.stat,
          c.stat_with_if_match,
          c.stat_with_if_none_match,
          c.read,
          c.read_with_if_match,
          c.read_with_if_none_match,
          c.write,
          c.write_can_multi,
          c.write_can_empty,
          c.write_can_append,
          c.write_multi_max_size,
          c.write_multi_min_size,
          c.write_total_max_size,
          c.create_dir,
          c.delete_feature,
          c.copy,
          c.rename,
          c.list,
          c.list_with_start_after,
          c.list_with_recursive,
          c.presign,
          c.presign_read,
          c.presign_stat,
          c.presign_write,
          c.stat_with_if_version_match,
          c.stat_with_if_version_not_match,
          c.stat_with_if_modified_since,
          c.stat_with_if_unmodified_since,
          c.stat_with_version,
          c.read_with_if_version_match,
          c.read_with_if_version_not_match,
          c.read_with_if_modified_since,
          c.read_with_if_unmodified_since,
          c.read_with_version,
          c.read_with_suffix,
          c.write_can_copy_from,
          c.write_with_if_match,
          c.write_with_if_none_match,
          c.write_with_if_version_match,
          c.write_with_if_version_not_match,
          c.write_with_if_not_exists,
          c.write_with_user_metadata,
          c.write_with_expires,
          c.write_with_checksum,
          c.delete_with_version,
          c.delete_with_recursive,
          c.delete_with_if_match,
          c.delete_with_if_none_match,
          c.delete_with_if_version_match,
          c.delete_with_if_version_not_match,
          c.delete_max_size,
          c.copy_with_if_not_exists,
          c.copy_with_if_match,
          c.copy_with_if_none_match,
          c.copy_with_if_version_match,
          c.copy_with_if_version_not_match,
          c.copy_with_source_version,
          c.copy_with_user_metadata,
          c.copy_with_content_type,
          c.copy_with_content_language,
          c.copy_can_multi,
          c.copy_multi_max_size,
          c.copy_multi_min_size,
          c.compose,
          c.compose_with_user_metadata,
          c.compose_with_if_match,
          c.compose_with_if_none_match,
          c.compose_with_if_version_match,
          c.compose_with_if_version_not_match,
          c.compose_with_if_not_exists,
          c.compose_with_source_version,
          c.compose_with_source_if_match,
          c.restore,
          c.restore_with_version,
          c.restore_with_if_not_exists,
          c.rename_with_if_not_exists,
          c.list_with_versions,
          c.list_with_deleted,
          c.list_with_glob,
          c.presign_delete};
}

// Positionally initializes the first `sizeof...(I)` members; only the one at
// `pos` is true.
template <std::size_t... I>
opendal::Capability OnlyTrueAt(std::size_t pos, std::index_sequence<I...>) {
  return opendal::Capability{(I == pos)...};
}

TEST(CapabilityTest, PositionalInitializerSetsEachFrozenMember) {
  for (std::size_t pos = 0; pos < kFrozenMembers; ++pos) {
    std::vector<std::uint64_t> expected(kFrozenMembers, 0);
    expected[pos] = 1;
    EXPECT_EQ(FrozenMembers(
                  OnlyTrueAt(pos, std::make_index_sequence<kFrozenMembers>())),
              expected)
        << "only positional initializer " << pos << " is true";
  }
}

TEST(CapabilityTest, PositionalInitializerReachesLimits) {
  // The first ten members are booleans, followed by three write size limits.
  opendal::Capability caps{false,
                           false,
                           false,
                           false,
                           false,
                           false,
                           true,
                           false,
                           false,
                           false,
                           std::uint64_t{1} << 40,
                           2,
                           3,
                           true};
  EXPECT_TRUE(caps.write);
  EXPECT_EQ(caps.write_multi_max_size, std::uint64_t{1} << 40);
  EXPECT_EQ(caps.write_multi_min_size, std::uint64_t{2});
  EXPECT_EQ(caps.write_total_max_size, std::uint64_t{3});
  EXPECT_TRUE(caps.create_dir);
}

static_assert(
    std::is_same_v<decltype(opendal::Capability::write_multi_max_size),
                   std::uint64_t>);
static_assert(
    std::is_same_v<decltype(opendal::Capability::write_multi_min_size),
                   std::uint64_t>);
static_assert(
    std::is_same_v<decltype(opendal::Capability::write_total_max_size),
                   std::uint64_t>);
static_assert(std::is_same_v<decltype(opendal::Capability::copy_multi_max_size),
                             std::uint64_t>);
static_assert(std::is_same_v<decltype(opendal::Capability::copy_multi_min_size),
                             std::uint64_t>);
static_assert(std::is_same_v<decltype(opendal::Capability::delete_max_size),
                             std::uint64_t>);

TEST(CapabilityTest, OperatorReportsCapability) {
  opendal::Operator op("memory");
  const auto caps = op.Info();
  EXPECT_TRUE(caps.read);
  EXPECT_TRUE(caps.write);
  EXPECT_TRUE(caps.delete_feature);
  EXPECT_EQ(caps.write_multi_max_size, 0);
  EXPECT_FALSE(caps.presign);
  EXPECT_FALSE(op.GetHints().shared);
}

TEST(CapabilityTest, FilesystemReportsSharedStorage) {
  opendal::Operator op(
      "fs", {{"root", std::filesystem::temp_directory_path().string()}});
  EXPECT_TRUE(op.GetHints().shared);
}

}  // namespace
