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

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <string>
#include <utility>

#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "opendal.hpp"
#include "utils/options_converter.hpp"

TEST(OptionsTest, ListOptionsPositionalInitializerReachesBridge) {
  // Every member in the order `data_structure.hpp` declared them before
  // `ListOptions` was generated.
  const opendal::ListOptions options{
      /*limit=*/16,
      /*start_after=*/"start_after",
      /*recursive=*/true,
      /*versions=*/true,
      /*deleted=*/true,
  };

  const auto ffi = opendal::utils::ToFfiOptions(options);

  EXPECT_TRUE(ffi.limit.has_value);
  EXPECT_EQ(ffi.limit.value, std::size_t{16});
  EXPECT_TRUE(ffi.start_after.has_value);
  EXPECT_EQ(std::string(ffi.start_after.value), "start_after");
  EXPECT_TRUE(ffi.recursive);
  EXPECT_TRUE(ffi.versions);
  EXPECT_TRUE(ffi.deleted);
}

TEST(OptionsTest, ListOptionsStructuredBindingsKeepMemberOrder) {
  opendal::ListOptions options;
  auto &[limit, start_after, recursive, versions, deleted] = options;

  EXPECT_EQ(&limit, &options.limit);
  EXPECT_EQ(&start_after, &options.start_after);
  EXPECT_EQ(&recursive, &options.recursive);
  EXPECT_EQ(&versions, &options.versions);
  EXPECT_EQ(&deleted, &options.deleted);
}

TEST(OptionsTest, ListOptionsKeepExplicitZeroLimit) {
  opendal::ListOptions options;
  options.limit = 0;

  const auto ffi = opendal::utils::ToFfiOptions(options);

  EXPECT_TRUE(ffi.limit.has_value);
  EXPECT_EQ(ffi.limit.value, std::size_t{0});
}

TEST(OptionsTest, DefaultListOptionsReachBridgeAbsent) {
  // A const object can be default-initialized only while each scalar member
  // has a default member initializer.
  const opendal::ListOptions options;

  const auto ffi = opendal::utils::ToFfiOptions(options);

  EXPECT_FALSE(ffi.limit.has_value);
  EXPECT_FALSE(ffi.start_after.has_value);
  EXPECT_FALSE(ffi.recursive);
  EXPECT_FALSE(ffi.versions);
  EXPECT_FALSE(ffi.deleted);
}

TEST(OptionsTest, StatOptionsPositionalInitializerReachesBridge) {
  const std::chrono::system_clock::time_point modified{
      std::chrono::seconds{1700000000} + std::chrono::microseconds{250}};
  const std::chrono::system_clock::time_point unmodified{
      std::chrono::microseconds{-1}};
  // Every member in the order `data_structure.hpp` declared them before
  // `StatOptions` was generated.
  const opendal::StatOptions options{
      /*version=*/"version",
      /*if_match=*/"if_match",
      /*if_none_match=*/"if_none_match",
      /*if_modified_since=*/modified,
      /*if_unmodified_since=*/unmodified,
      /*override_content_type=*/"override_content_type",
      /*override_cache_control=*/"override_cache_control",
      /*override_content_disposition=*/"override_content_disposition",
  };

  const auto ffi = opendal::utils::ToFfiOptions(options);

  EXPECT_TRUE(ffi.version.has_value);
  EXPECT_EQ(std::string(ffi.version.value), "version");
  EXPECT_TRUE(ffi.if_match.has_value);
  EXPECT_EQ(std::string(ffi.if_match.value), "if_match");
  EXPECT_TRUE(ffi.if_none_match.has_value);
  EXPECT_EQ(std::string(ffi.if_none_match.value), "if_none_match");
  EXPECT_TRUE(ffi.if_modified_since.has_value);
  EXPECT_EQ(ffi.if_modified_since.seconds, std::int64_t{1700000000});
  EXPECT_EQ(ffi.if_modified_since.nanoseconds, std::uint32_t{250000});
  // A time before the epoch keeps a non-negative nanosecond part.
  EXPECT_TRUE(ffi.if_unmodified_since.has_value);
  EXPECT_EQ(ffi.if_unmodified_since.seconds, std::int64_t{-1});
  EXPECT_EQ(ffi.if_unmodified_since.nanoseconds, std::uint32_t{999999000});
  EXPECT_TRUE(ffi.override_content_type.has_value);
  EXPECT_EQ(std::string(ffi.override_content_type.value),
            "override_content_type");
  EXPECT_TRUE(ffi.override_cache_control.has_value);
  EXPECT_EQ(std::string(ffi.override_cache_control.value),
            "override_cache_control");
  EXPECT_TRUE(ffi.override_content_disposition.has_value);
  EXPECT_EQ(std::string(ffi.override_content_disposition.value),
            "override_content_disposition");
}

TEST(OptionsTest, StatOptionsStructuredBindingsKeepMemberOrder) {
  opendal::StatOptions options;
  auto &[version, if_match, if_none_match, if_modified_since,
         if_unmodified_since, override_content_type, override_cache_control,
         override_content_disposition] = options;

  EXPECT_EQ(&version, &options.version);
  EXPECT_EQ(&if_match, &options.if_match);
  EXPECT_EQ(&if_none_match, &options.if_none_match);
  EXPECT_EQ(&if_modified_since, &options.if_modified_since);
  EXPECT_EQ(&if_unmodified_since, &options.if_unmodified_since);
  EXPECT_EQ(&override_content_type, &options.override_content_type);
  EXPECT_EQ(&override_cache_control, &options.override_cache_control);
  EXPECT_EQ(&override_content_disposition,
            &options.override_content_disposition);
}

TEST(OptionsTest, DefaultStatOptionsReachBridgeAbsent) {
  const opendal::StatOptions options;

  const auto ffi = opendal::utils::ToFfiOptions(options);

  EXPECT_FALSE(ffi.version.has_value);
  EXPECT_FALSE(ffi.if_match.has_value);
  EXPECT_FALSE(ffi.if_none_match.has_value);
  EXPECT_FALSE(ffi.if_modified_since.has_value);
  EXPECT_FALSE(ffi.if_unmodified_since.has_value);
  EXPECT_FALSE(ffi.override_content_type.has_value);
  EXPECT_FALSE(ffi.override_cache_control.has_value);
  EXPECT_FALSE(ffi.override_content_disposition.has_value);
}

TEST(OptionsTest, StatOptionsOverridesSucceedOnMemory) {
  opendal::Operator op("memory");
  op.Write("stat_overrides", "hello");

  opendal::StatOptions options;
  options.override_content_type = "text/plain";
  options.override_cache_control = "no-cache";
  options.override_content_disposition = "attachment";

  EXPECT_EQ(op.Stat("stat_overrides", options).content_length, 5);
}

TEST(OptionsTest, StatOptionsErrorsStartWithErrorKind) {
  using ::testing::AllOf;
  using ::testing::HasSubstr;
  using ::testing::StartsWith;
  using ::testing::ThrowsMessage;

  opendal::Operator op("memory");
  op.Write("stat_errors", "hello");

  // With valid, supported options, a missing file fails with `NotFound`. The
  // memory service ignores the `override_*` members.
  opendal::StatOptions overrides;
  overrides.override_content_type = "text/plain";
  overrides.override_cache_control = "no-cache";
  overrides.override_content_disposition = "attachment";
  for (const auto &options : {opendal::StatOptions{}, overrides}) {
    EXPECT_THAT([&] { op.Stat("stat_errors_missing", options); },
                ThrowsMessage<std::exception>(StartsWith("NotFound")));
  }

  // The memory service advertises none of these conditions, so core rejects
  // each one once it arrives, before looking for the file.
  opendal::StatOptions version;
  version.version = "version";
  opendal::StatOptions if_match;
  if_match.if_match = "etag";
  opendal::StatOptions if_none_match;
  if_none_match.if_none_match = "etag";
  opendal::StatOptions if_modified_since;
  if_modified_since.if_modified_since = std::chrono::system_clock::now();
  opendal::StatOptions if_unmodified_since;
  if_unmodified_since.if_unmodified_since = std::chrono::system_clock::now();
  const std::pair<std::string, opendal::StatOptions> cases[] = {
      {"version", version},
      {"if_match", if_match},
      {"if_none_match", if_none_match},
      {"if_modified_since", if_modified_since},
      {"if_unmodified_since", if_unmodified_since},
  };
  for (const auto &item : cases) {
    for (const char *path : {"stat_errors", "stat_errors_missing"}) {
      EXPECT_THAT([&] { op.Stat(path, item.second); },
                  ThrowsMessage<std::exception>(AllOf(
                      StartsWith("Unsupported"),
                      HasSubstr("with the arguments " + item.first + "."))))
          << item.first << " on " << path;
    }
  }
}

TEST(OptionsTest, DeleteOptionsPositionalInitializerReachesBridge) {
  // Every member in the order `data_structure.hpp` declared them before
  // `DeleteOptions` was generated.
  const opendal::DeleteOptions options{
      /*version=*/"version",
      /*recursive=*/true,
  };

  const auto ffi = opendal::utils::ToFfiOptions(options);

  EXPECT_TRUE(ffi.version.has_value);
  EXPECT_EQ(std::string(ffi.version.value), "version");
  EXPECT_TRUE(ffi.recursive);
}

TEST(OptionsTest, DeleteOptionsStructuredBindingsKeepMemberOrder) {
  opendal::DeleteOptions options;
  auto &[version, recursive] = options;

  EXPECT_EQ(&version, &options.version);
  EXPECT_EQ(&recursive, &options.recursive);
}

TEST(OptionsTest, DefaultDeleteOptionsReachBridgeAbsent) {
  const opendal::DeleteOptions options;

  const auto ffi = opendal::utils::ToFfiOptions(options);

  EXPECT_FALSE(ffi.version.has_value);
  EXPECT_FALSE(ffi.recursive);
}

TEST(OptionsTest, DeleteOptionsRecursiveScopesOnMemory) {
  opendal::Operator op("memory");
  const auto write_tree = [&] {
    op.Write("a/x", "x");
    op.Write("a/sub/y", "y");
    op.Write("ab/z", "z");
  };

  // The default deletes a single object.
  write_tree();
  op.Remove("a/x", opendal::DeleteOptions{});
  EXPECT_FALSE(op.Exists("a/x"));
  EXPECT_TRUE(op.Exists("a/sub/y"));
  EXPECT_TRUE(op.Exists("ab/z"));

  // With a trailing slash, a recursive delete removes the directory and its
  // descendants only.
  write_tree();
  opendal::DeleteOptions recursive;
  recursive.recursive = true;
  op.Remove("a/", recursive);
  EXPECT_FALSE(op.Exists("a/x"));
  EXPECT_FALSE(op.Exists("a/sub/y"));
  EXPECT_TRUE(op.Exists("ab/z"));

  // Without it, the memory service also matches entries under `ab/`.
  write_tree();
  op.Remove("a", recursive);
  EXPECT_FALSE(op.Exists("a/x"));
  EXPECT_FALSE(op.Exists("a/sub/y"));
  EXPECT_FALSE(op.Exists("ab/z"));
}

TEST(OptionsTest, DeleteOptionsErrorsStartWithErrorKind) {
  using ::testing::AllOf;
  using ::testing::HasSubstr;
  using ::testing::StartsWith;
  using ::testing::ThrowsMessage;

  opendal::Operator op("memory");
  op.Write("delete_errors", "hello");

  // With valid, supported options, deleting a missing file succeeds.
  opendal::DeleteOptions recursive;
  recursive.recursive = true;
  for (const auto &options : {opendal::DeleteOptions{}, recursive}) {
    EXPECT_NO_THROW(op.Remove("delete_errors_missing", options));
    EXPECT_NO_THROW(op.Remove("delete_errors_missing/", options));
  }

  // The memory service does not advertise versioned deletes, so core rejects
  // `version` before looking for the file, and the file stays.
  ASSERT_FALSE(op.Info().delete_with_version);
  opendal::DeleteOptions version;
  version.version = "version";
  for (const char *path : {"delete_errors", "delete_errors_missing"}) {
    EXPECT_THAT([&] { op.Remove(path, version); },
                ThrowsMessage<std::exception>(
                    AllOf(StartsWith("Unsupported"),
                          HasSubstr("with the arguments version."))))
        << path;
  }
  EXPECT_TRUE(op.Exists("delete_errors"));
}
