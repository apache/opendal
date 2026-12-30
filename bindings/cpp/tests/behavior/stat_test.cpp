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

#include <gmock/gmock.h>

#include <iostream>
#include <string>
#include <utility>
#include <vector>

#include "../framework/test_framework.hpp"

namespace opendal::test {

namespace {

class ScopedStatTestCleanup {
 public:
  explicit ScopedStatTestCleanup(const opendal::Operator& op) : op_(op) {}

  ~ScopedStatTestCleanup() noexcept {
    for (auto it = paths_.rbegin(); it != paths_.rend(); ++it) {
      try {
        CleanupPathVersions(op_, *it);
      } catch (const std::exception& err) {
        std::cerr << "Stat test cleanup failed for '" << *it
                  << "': " << err.what() << '\n';
      } catch (...) {
        std::cerr << "Stat test cleanup failed for '" << *it
                  << "': unknown exception\n";
      }
    }
  }

  void TrackPath(std::string path) { paths_.push_back(std::move(path)); }

 private:
  const opendal::Operator& op_;
  std::vector<std::string> paths_;
};

}  // namespace

class StatBehaviorTest : public OpenDALTest {
 protected:
  void SetUp() override { OpenDALTest::SetUp(); }
};

OPENDAL_TEST_F(StatBehaviorTest, StatWithIfVersionMatch) {
  if (!capability_.stat || !capability_.stat_with_if_version_match ||
      !supports_write()) {
    GTEST_SKIP() << "Conditional stat (if_version_match) not supported";
  }

  ScopedStatTestCleanup cleanup(op_);
  auto path = random_path();
  auto missing_path = random_path();
  cleanup.TrackPath(path);

  op_.Write(path, "v1-payload");
  auto meta1 = op_.Stat(path);
  ASSERT_TRUE(meta1.Version().has_value()) << "Stat metadata must have version";
  const std::string version1 = *meta1.Version();

  opendal::StatOptions match_v1;
  match_v1.if_version_match = version1;
  auto matched = op_.Stat(path, match_v1);
  EXPECT_EQ(matched.ContentLength(), 10U);
  EXPECT_EQ(matched.Version(), version1);

  EXPECT_THAT([&] { op_.Stat(missing_path, match_v1); },
              ::testing::ThrowsMessage<std::exception>(
                  ::testing::StartsWith("NotFound")));

  op_.Write(path, "v2-payload-longer");
  auto meta2 = op_.Stat(path);
  ASSERT_TRUE(meta2.Version().has_value())
      << "Overwritten stat metadata must have version";
  ASSERT_NE(*meta2.Version(), version1)
      << "Overwrite must produce a new object version";
  EXPECT_THAT([&] { op_.Stat(path, match_v1); },
              ::testing::ThrowsMessage<std::exception>(
                  ::testing::StartsWith("ConditionNotMatch")));
}

OPENDAL_TEST_F(StatBehaviorTest, StatWithIfVersionNotMatch) {
  if (!capability_.stat || !capability_.stat_with_if_version_not_match ||
      !supports_write()) {
    GTEST_SKIP() << "Conditional stat (if_version_not_match) not supported";
  }

  ScopedStatTestCleanup cleanup(op_);
  auto path = random_path();
  auto missing_path = random_path();
  cleanup.TrackPath(path);

  op_.Write(path, "v1-payload");
  auto meta1 = op_.Stat(path);
  ASSERT_TRUE(meta1.Version().has_value()) << "Stat metadata must have version";
  const std::string version1 = *meta1.Version();

  opendal::StatOptions not_v1;
  not_v1.if_version_not_match = version1;
  EXPECT_THAT([&] { op_.Stat(path, not_v1); },
              ::testing::ThrowsMessage<std::exception>(
                  ::testing::StartsWith("ConditionNotMatch")));

  EXPECT_THAT([&] { op_.Stat(missing_path, not_v1); },
              ::testing::ThrowsMessage<std::exception>(
                  ::testing::StartsWith("NotFound")));

  op_.Write(path, "v2-payload-longer");
  auto meta2 = op_.Stat(path);
  ASSERT_TRUE(meta2.Version().has_value())
      << "Overwritten stat metadata must have version";
  ASSERT_NE(*meta2.Version(), version1)
      << "Overwrite must produce a new object version";
  auto updated = op_.Stat(path, not_v1);
  EXPECT_EQ(updated.ContentLength(), 17U);
  EXPECT_EQ(updated.Version(), meta2.Version());
}

OPENDAL_TEST_F(StatBehaviorTest, StatWithChecksumHint) {
  if (!capability_.stat || !supports_write()) {
    GTEST_SKIP() << "Stat or write not supported";
  }

  ScopedStatTestCleanup cleanup(op_);
  auto path = random_path();
  auto missing_path = random_path();
  cleanup.TrackPath(path);

  const std::string payload = "checksum-hint-payload";
  op_.Write(path, payload);

  opendal::StatOptions options;
  options.checksum = true;
  auto metadata = op_.Stat(path, options);
  EXPECT_TRUE(metadata.IsFile());
  EXPECT_EQ(metadata.ContentLength(), payload.size());
  if (const auto& checksum = metadata.Checksum()) {
    EXPECT_FALSE(checksum->algorithm.empty());
    EXPECT_FALSE(checksum->digest.empty());
  }

  EXPECT_THAT([&] { op_.Stat(missing_path, options); },
              ::testing::ThrowsMessage<std::exception>(
                  ::testing::StartsWith("NotFound")));
}

}  // namespace opendal::test
