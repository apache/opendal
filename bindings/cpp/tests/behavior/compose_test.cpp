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

class ScopedComposeTestCleanup {
 public:
  explicit ScopedComposeTestCleanup(const opendal::Operator& op) : op_(op) {}

  ~ScopedComposeTestCleanup() noexcept {
    for (auto it = paths_.rbegin(); it != paths_.rend(); ++it) {
      try {
        CleanupPathVersions(op_, *it);
      } catch (const std::exception& err) {
        std::cerr << "Compose test cleanup failed for '" << *it
                  << "': " << err.what() << '\n';
      } catch (...) {
        std::cerr << "Compose test cleanup failed for '" << *it
                  << "': unknown exception\n";
      }
    }
  }

  void TrackPath(std::string path) { paths_.push_back(std::move(path)); }

 private:
  const opendal::Operator& op_;
  std::vector<std::string> paths_;
};

bool HasUsableIfNotChangedIdentity(const opendal::Metadata& meta,
                                   bool supports_version) {
  if (supports_version && meta.version.has_value()) {
    return true;
  }
  if (meta.etag.has_value() && meta.etag->rfind("W/\"", 0) != 0) {
    return true;
  }
  return false;
}

}  // namespace

class ComposeBehaviorTest : public OpenDALTest {
 protected:
  void SetUp() override { OpenDALTest::SetUp(); }
};

// Test composing ordered (including repeated) source objects into a target.
OPENDAL_TEST_F(ComposeBehaviorTest, ComposeOrderedSources) {
  if (!capability_.compose || !capability_.read || !supports_write()) {
    GTEST_SKIP() << "Compose operations not supported by service: "
                 << TestConfig::instance().service_name();
  }

  ScopedComposeTestCleanup cleanup(op_);
  auto first = random_path();
  auto second = random_path();
  auto target = random_path();
  cleanup.TrackPath(first);
  cleanup.TrackPath(second);
  cleanup.TrackPath(target);

  op_.Write(first, "a");
  op_.Write(second, "bc");

  auto meta = op_.Compose({first, first, second}, target);
  EXPECT_EQ(meta.ContentLength(), 4U);
  EXPECT_EQ(op_.Read(target), "aabc");
  // Sources are preserved.
  EXPECT_EQ(op_.Read(first), "a");
  EXPECT_EQ(op_.Read(second), "bc");
}

// Test conditional compose with if_not_exists.
OPENDAL_TEST_F(ComposeBehaviorTest, ComposeWithIfNotExists) {
  if (!capability_.compose || !capability_.compose_with_if_not_exists ||
      !capability_.read || !supports_write()) {
    GTEST_SKIP() << "Conditional compose (if_not_exists) not supported by "
                    "service: "
                 << TestConfig::instance().service_name();
  }

  ScopedComposeTestCleanup cleanup(op_);
  auto source = random_path();
  auto target = random_path();
  cleanup.TrackPath(source);
  cleanup.TrackPath(target);

  op_.Write(source, "payload");

  opendal::ComposeOptions options;
  options.if_not_exists = true;
  auto meta = op_.Compose({source}, target, options);
  EXPECT_EQ(meta.ContentLength(), 7U);
  EXPECT_EQ(op_.Read(target), "payload");

  EXPECT_THAT([&] { op_.Compose({source}, target, options); },
              ::testing::ThrowsMessage<std::exception>(
                  ::testing::StartsWith("ConditionNotMatch")));
}

// Test conditional compose with destination if_not_changed.
OPENDAL_TEST_F(ComposeBehaviorTest, ComposeWithDestinationIfNotChanged) {
  if (!capability_.compose || !capability_.read || !supports_write() ||
      !capability_.stat ||
      (!capability_.compose_with_if_version_match &&
       !capability_.compose_with_if_match)) {
    GTEST_SKIP() << "Conditional compose (if_not_changed) not supported by "
                    "service: "
                 << TestConfig::instance().service_name();
  }

  ScopedComposeTestCleanup cleanup(op_);
  auto source = random_path();
  auto target = random_path();
  cleanup.TrackPath(source);
  cleanup.TrackPath(target);

  op_.Write(source, "new");
  op_.Write(target, "old");
  auto stale = op_.Stat(target);
  if (!HasUsableIfNotChangedIdentity(
          stale, capability_.compose_with_if_version_match)) {
    GTEST_SKIP() << "Stat metadata lacks usable identity for if_not_changed";
  }

  op_.Write(target, "replacement");
  auto fresh = op_.Stat(target);

  opendal::ComposeOptions stale_opts;
  stale_opts.if_not_changed = stale;
  EXPECT_THAT([&] { op_.Compose({source}, target, stale_opts); },
              ::testing::ThrowsMessage<std::exception>(
                  ::testing::StartsWith("ConditionNotMatch")));
  EXPECT_EQ(op_.Read(target), "replacement");

  if (HasUsableIfNotChangedIdentity(
          fresh, capability_.compose_with_if_version_match)) {
    opendal::ComposeOptions fresh_opts;
    fresh_opts.if_not_changed = fresh;
    auto meta = op_.Compose({source}, target, fresh_opts);
    EXPECT_EQ(meta.ContentLength(), 3U);
    EXPECT_EQ(op_.Read(target), "new");
  }
}

// Test ComposeSources with per-source options.
OPENDAL_TEST_F(ComposeBehaviorTest, ComposeSourcesWithIfNotChanged) {
  if (!capability_.compose || !capability_.read || !supports_write() ||
      !capability_.stat ||
      (!capability_.compose_with_source_version &&
       !capability_.compose_with_source_if_match)) {
    GTEST_SKIP() << "Source-conditioned compose not supported by service: "
                 << TestConfig::instance().service_name();
  }

  ScopedComposeTestCleanup cleanup(op_);
  auto first = random_path();
  auto second = random_path();
  auto target = random_path();
  cleanup.TrackPath(first);
  cleanup.TrackPath(second);
  cleanup.TrackPath(target);

  op_.Write(first, "hello ");
  op_.Write(second, "world");
  auto first_meta = op_.Stat(first);
  if (!HasUsableIfNotChangedIdentity(first_meta,
                                     capability_.compose_with_source_version)) {
    GTEST_SKIP() << "Stat metadata lacks usable source identity";
  }

  opendal::ComposeSourceOptions first_opts;
  first_opts.if_not_changed = first_meta;
  auto result = op_.ComposeSources({{first, first_opts}, {second}}, target);
  EXPECT_EQ(result.ContentLength(), 11U);
  EXPECT_EQ(op_.Read(target), "hello world");
}

}  // namespace opendal::test
