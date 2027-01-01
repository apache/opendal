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

#include <exception>
#include <iostream>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "../framework/test_framework.hpp"

namespace opendal::test {

namespace {

class ScopedCopyTestCleanup {
 public:
  explicit ScopedCopyTestCleanup(const opendal::Operator& op) : op_(op) {}

  ~ScopedCopyTestCleanup() noexcept {
    for (auto it = paths_.rbegin(); it != paths_.rend(); ++it) {
      try {
        CleanupPathVersions(op_, *it);
      } catch (const std::exception& err) {
        std::cerr << "Copy test cleanup failed for '" << *it
                  << "': " << err.what() << '\n';
      } catch (...) {
        std::cerr << "Copy test cleanup failed for '" << *it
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

class CopyBehaviorTest : public OpenDALTest {
 protected:
  bool SupportsConditionalCopy() const {
    return supports_copy() && supports_write() && supports_delete() &&
           capability_.read && capability_.stat;
  }

  // The source stays unchanged while the destination gets a new identity.
  template <typename SetConditions>
  void CheckDestinationCondition(SetConditions set_conditions) {
    ScopedCopyTestCleanup cleanup(op_);
    const auto source = random_path();
    const auto target = random_path();
    cleanup.TrackPath(source);
    cleanup.TrackPath(target);
    op_.Write(source, "source");
    op_.Write(target, "old");
    const auto old = op_.Stat(target);
    op_.Write(target, "current");
    const auto current = op_.Stat(target);

    CopyOptions reject;
    CopyOptions accept;
    ASSERT_NO_FATAL_FAILURE(set_conditions(old, current, reject, accept));
    EXPECT_THAT([&] { op_.Copy(source, target, reject); },
                ::testing::ThrowsMessage<std::exception>(
                    ::testing::StartsWith("ConditionNotMatch")));
    ASSERT_EQ(op_.Read(target), "current");
    op_.Copy(source, target, accept);
    EXPECT_EQ(op_.Read(target), "source");
  }
};

OPENDAL_TEST_F(CopyBehaviorTest, CopyWithIfNotChanged) {
  if (!SupportsConditionalCopy() || (!capability_.copy_with_if_version_match &&
                                     !capability_.copy_with_if_match)) {
    GTEST_SKIP() << "Copy with a destination snapshot not supported";
  }

  CheckDestinationCondition([](const Metadata& old, const Metadata& current,
                               CopyOptions& reject, CopyOptions& accept) {
    reject.if_not_changed = old;
    accept.if_not_changed = current;
  });
}

OPENDAL_TEST_F(CopyBehaviorTest, CopyWithIfNoneMatch) {
  if (!SupportsConditionalCopy() || !capability_.copy_with_if_none_match) {
    GTEST_SKIP() << "Copy with if_none_match not supported";
  }

  CheckDestinationCondition([](const Metadata& old, const Metadata& current,
                               CopyOptions& reject, CopyOptions& accept) {
    ASSERT_TRUE(old.etag.has_value());
    ASSERT_TRUE(current.etag.has_value());
    reject.if_none_match = current.etag;
    accept.if_none_match = old.etag;
  });
}

OPENDAL_TEST_F(CopyBehaviorTest, CopyWithIfVersionMatch) {
  if (!SupportsConditionalCopy() || !capability_.copy_with_if_version_match) {
    GTEST_SKIP() << "Copy with if_version_match not supported";
  }

  CheckDestinationCondition([](const Metadata& old, const Metadata& current,
                               CopyOptions& reject, CopyOptions& accept) {
    ASSERT_TRUE(old.version.has_value());
    ASSERT_TRUE(current.version.has_value());
    reject.if_version_match = old.version;
    accept.if_version_match = current.version;
  });
}

OPENDAL_TEST_F(CopyBehaviorTest, CopyWithIfVersionNotMatch) {
  if (!SupportsConditionalCopy() ||
      !capability_.copy_with_if_version_not_match) {
    GTEST_SKIP() << "Copy with if_version_not_match not supported";
  }

  CheckDestinationCondition([](const Metadata& old, const Metadata& current,
                               CopyOptions& reject, CopyOptions& accept) {
    ASSERT_TRUE(old.version.has_value());
    ASSERT_TRUE(current.version.has_value());
    reject.if_version_not_match = current.version;
    accept.if_version_not_match = old.version;
  });
}

OPENDAL_TEST_F(CopyBehaviorTest, CopyReplaceMetadataInPlace) {
  if (!supports_copy() || !capability_.copy_with_replace_metadata ||
      !supports_write() || !capability_.write_with_user_metadata ||
      !capability_.read || !capability_.stat || !supports_delete()) {
    GTEST_SKIP() << "In-place metadata replacement not supported";
  }

  ScopedCopyTestCleanup cleanup(op_);
  const auto path = random_path();
  cleanup.TrackPath(path);

  WriteOptions write;
  write.user_metadata =
      std::unordered_map<std::string, std::string>{{"old", "value"}};
  op_.Write(path, "payload", write);
  ASSERT_EQ(op_.Stat(path).user_metadata, write.user_metadata);

  // A copy without presentation headers gives the service defaults.
  CopyOptions clear;
  clear.replace_metadata = true;
  op_.Copy(path, path, clear);
  const auto cleared = op_.Stat(path);
  EXPECT_TRUE(!cleared.user_metadata || cleared.user_metadata->empty());
  EXPECT_EQ(op_.Read(path), "payload");

  op_.Write(path, "payload", write);
  CopyOptions options;
  options.replace_metadata = true;
  options.content_type = "text/plain";
  options.content_language = "fr-CA, en";
  options.content_disposition = "inline";
  options.content_encoding = "identity";
  options.cache_control = "max-age=60";
  op_.Copy(path, path, options);

  const auto replaced = op_.Stat(path);
  EXPECT_TRUE(!replaced.user_metadata || replaced.user_metadata->empty());
  EXPECT_TRUE(!replaced.content_type ||
              replaced.content_type == options.content_type ||
              replaced.content_type == cleared.content_type);
  EXPECT_TRUE(!replaced.content_language ||
              replaced.content_language == options.content_language ||
              replaced.content_language == cleared.content_language);
  EXPECT_TRUE(!replaced.content_disposition ||
              replaced.content_disposition == options.content_disposition ||
              replaced.content_disposition == cleared.content_disposition);
  EXPECT_TRUE(!replaced.content_encoding ||
              replaced.content_encoding == options.content_encoding ||
              replaced.content_encoding == cleared.content_encoding);
  EXPECT_TRUE(!replaced.cache_control ||
              replaced.cache_control == options.cache_control ||
              replaced.cache_control == cleared.cache_control);
  EXPECT_EQ(op_.Read(path), "payload");
}

OPENDAL_TEST_F(CopyBehaviorTest, CopyWithUserMetadata) {
  if (!supports_copy() || !capability_.copy_with_replace_metadata ||
      !capability_.copy_with_user_metadata || !supports_write() ||
      !capability_.write_with_user_metadata || !capability_.read ||
      !capability_.stat || !supports_delete()) {
    GTEST_SKIP() << "Copy with user metadata not supported";
  }

  ScopedCopyTestCleanup cleanup(op_);
  const auto source = random_path();
  const auto target = random_path();
  cleanup.TrackPath(source);
  cleanup.TrackPath(target);

  WriteOptions write;
  write.user_metadata =
      std::unordered_map<std::string, std::string>{{"old", "value"}};
  op_.Write(source, "payload", write);

  CopyOptions options;
  options.replace_metadata = true;
  options.user_metadata =
      std::unordered_map<std::string, std::string>{{"owner", "cpp"}};
  op_.Copy(source, target, options);
  EXPECT_EQ(op_.Stat(target).user_metadata, options.user_metadata);
  EXPECT_EQ(op_.Read(target), "payload");
  EXPECT_EQ(op_.Stat(source).user_metadata, write.user_metadata);
  EXPECT_EQ(op_.Read(source), "payload");

  options.user_metadata.emplace();
  op_.Copy(target, target, options);
  const auto cleared = op_.Stat(target);
  EXPECT_TRUE(!cleared.user_metadata || cleared.user_metadata->empty());
  EXPECT_EQ(op_.Read(target), "payload");
}

}  // namespace opendal::test
