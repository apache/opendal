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

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <filesystem>
#include <ios>
#include <optional>
#include <string>
#include <system_error>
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

TEST(OptionsTest, ReadOptionsPositionalInitializerReachesBridge) {
  const std::chrono::system_clock::time_point modified{
      std::chrono::seconds{1700000000} + std::chrono::microseconds{250}};
  const std::chrono::system_clock::time_point unmodified{
      std::chrono::microseconds{-1}};
  // Every member in the order `data_structure.hpp` declared them before
  // `ReadOptions` was generated.
  const opendal::ReadOptions options{
      /*range=*/opendal::ReadRange::Range(3, 10),
      /*version=*/"version",
      /*if_match=*/"if_match",
      /*if_none_match=*/"if_none_match",
      /*if_modified_since=*/modified,
      /*if_unmodified_since=*/unmodified,
      /*content_length_hint=*/std::uint64_t{42},
      /*concurrent=*/4,
      /*chunk=*/16,
      /*gap=*/32,
      /*override_content_type=*/"override_content_type",
      /*override_cache_control=*/"override_cache_control",
      /*override_content_disposition=*/"override_content_disposition",
  };

  const auto ffi = opendal::utils::ToFfiOptions(options);

  EXPECT_EQ(ffi.range.kind, std::uint8_t{2});
  EXPECT_EQ(ffi.range.start, std::uint64_t{3});
  EXPECT_EQ(ffi.range.end, std::uint64_t{10});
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
  EXPECT_TRUE(ffi.content_length_hint.has_value);
  EXPECT_EQ(ffi.content_length_hint.value, std::uint64_t{42});
  EXPECT_EQ(ffi.concurrent, std::size_t{4});
  EXPECT_TRUE(ffi.chunk.has_value);
  EXPECT_EQ(ffi.chunk.value, std::size_t{16});
  EXPECT_TRUE(ffi.gap.has_value);
  EXPECT_EQ(ffi.gap.value, std::size_t{32});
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

TEST(OptionsTest, ReadOptionsStructuredBindingsKeepMemberOrder) {
  opendal::ReadOptions options;
  auto &[range, version, if_match, if_none_match, if_modified_since,
         if_unmodified_since, content_length_hint, concurrent, chunk, gap,
         override_content_type, override_cache_control,
         override_content_disposition] = options;

  EXPECT_EQ(&range, &options.range);
  EXPECT_EQ(&version, &options.version);
  EXPECT_EQ(&if_match, &options.if_match);
  EXPECT_EQ(&if_none_match, &options.if_none_match);
  EXPECT_EQ(&if_modified_since, &options.if_modified_since);
  EXPECT_EQ(&if_unmodified_since, &options.if_unmodified_since);
  EXPECT_EQ(&content_length_hint, &options.content_length_hint);
  EXPECT_EQ(&concurrent, &options.concurrent);
  EXPECT_EQ(&chunk, &options.chunk);
  EXPECT_EQ(&gap, &options.gap);
  EXPECT_EQ(&override_content_type, &options.override_content_type);
  EXPECT_EQ(&override_cache_control, &options.override_cache_control);
  EXPECT_EQ(&override_content_disposition,
            &options.override_content_disposition);
}

TEST(OptionsTest, DefaultReadOptionsReachBridgeAbsent) {
  const opendal::ReadOptions options;

  const auto ffi = opendal::utils::ToFfiOptions(options);

  EXPECT_EQ(ffi.range.kind, std::uint8_t{0});
  EXPECT_EQ(ffi.range.start, std::uint64_t{0});
  EXPECT_EQ(ffi.range.end, std::uint64_t{0});
  EXPECT_FALSE(ffi.version.has_value);
  EXPECT_FALSE(ffi.if_match.has_value);
  EXPECT_FALSE(ffi.if_none_match.has_value);
  EXPECT_FALSE(ffi.if_modified_since.has_value);
  EXPECT_FALSE(ffi.if_unmodified_since.has_value);
  EXPECT_FALSE(ffi.content_length_hint.has_value);
  EXPECT_EQ(ffi.concurrent, std::size_t{0});
  EXPECT_FALSE(ffi.chunk.has_value);
  EXPECT_FALSE(ffi.gap.has_value);
  EXPECT_FALSE(ffi.override_content_type.has_value);
  EXPECT_FALSE(ffi.override_cache_control.has_value);
  EXPECT_FALSE(ffi.override_content_disposition.has_value);
}

TEST(OptionsTest, ReadOptionsRangesReadOnMemory) {
  opendal::Operator op("memory");
  op.Write("read_ranges", "0123456789");

  const std::pair<opendal::ReadRange, std::string> cases[] = {
      {opendal::ReadRange::Full(), "0123456789"},
      {opendal::ReadRange::Offset(7), "789"},
      {opendal::ReadRange::Range(2, 5), "234"},
      {opendal::ReadRange::Suffix(2), "89"},
      // A suffix reads at most the whole file.
      {opendal::ReadRange::Suffix(1024), "0123456789"},
      // An `end` that is not after `start` reads nothing, as on `main`, even
      // past the end of the file.
      {opendal::ReadRange::Range(5, 5), ""},
      {opendal::ReadRange::Range(5, 3), ""},
      {opendal::ReadRange::Range(11, 11), ""},
      {opendal::ReadRange::Range(12, 11), ""},
  };
  for (const auto &item : cases) {
    opendal::ReadOptions options;
    options.range = item.first;
    EXPECT_EQ(op.Read("read_ranges", options), item.second)
        << static_cast<int>(item.first.type) << " " << item.first.start << " "
        << item.first.end;
  }

  // Otherwise, a range that ends past the end of the file fails.
  opendal::ReadOptions past_end;
  past_end.range = opendal::ReadRange::Range(0, 10);
  EXPECT_EQ(op.Read("read_ranges", past_end), "0123456789");
  for (const auto &range :
       {opendal::ReadRange::Range(0, 11), opendal::ReadRange::Range(2, 11),
        opendal::ReadRange::Range(10, 11)}) {
    past_end.range = range;
    EXPECT_THROW(op.Read("read_ranges", past_end), std::exception)
        << range.start << " " << range.end;
  }
}

TEST(OptionsTest, ReadOptionsSucceedOnMemory) {
  opendal::Operator op("memory");
  op.Write("read_succeed", "0123456789");

  opendal::ReadOptions content_length_hint;
  content_length_hint.content_length_hint = 10;
  opendal::ReadOptions concurrent;
  concurrent.chunk = 3;
  concurrent.concurrent = 2;
  opendal::ReadOptions gap;
  gap.gap = 0;
  opendal::ReadOptions overrides;
  overrides.override_content_type = "text/plain";
  overrides.override_cache_control = "no-cache";
  overrides.override_content_disposition = "attachment";
  for (const auto &options :
       {content_length_hint, concurrent, gap, overrides}) {
    EXPECT_EQ(op.Read("read_succeed", options), "0123456789");
  }

  // `chunk` reaches core: on `memory`, only a chunked read rejects an offset
  // past the end, and `0` reads as `std::nullopt` does.
  opendal::ReadOptions past_end;
  past_end.range = opendal::ReadRange::Offset(100);
  EXPECT_EQ(op.Read("read_succeed", past_end), "");
  past_end.chunk = 0;
  EXPECT_EQ(op.Read("read_succeed", past_end), "");
  past_end.chunk = 4;
  EXPECT_THAT([&] { op.Read("read_succeed", past_end); },
              ::testing::ThrowsMessage<std::exception>(
                  ::testing::StartsWith("RangeNotSatisfied")));
}

TEST(OptionsTest, ReadOptionsErrorsStartWithErrorKind) {
  using ::testing::AllOf;
  using ::testing::HasSubstr;
  using ::testing::StartsWith;
  using ::testing::ThrowsMessage;

  opendal::Operator op("memory");
  op.Write("read_errors", "hello");

  // With valid, supported options, a missing file fails with `NotFound`. The
  // memory service ignores the `override_*` members.
  opendal::ReadOptions overrides;
  overrides.override_content_type = "text/plain";
  overrides.override_cache_control = "no-cache";
  overrides.override_content_disposition = "attachment";
  for (const auto &options : {opendal::ReadOptions{}, overrides}) {
    EXPECT_THAT([&] { op.Read("read_errors_missing", options); },
                ThrowsMessage<std::exception>(StartsWith("NotFound")));
  }

  // An empty range returns an empty buffer without looking for the file.
  opendal::ReadOptions empty;
  empty.range = opendal::ReadRange::Range(0, 0);
  EXPECT_EQ(op.Read("read_errors_missing", empty), "");

  // The memory service advertises none of these conditions, so core rejects
  // each one once it arrives, before looking for the file, even for an empty
  // range.
  const auto info = op.Info();
  ASSERT_FALSE(info.read_with_version);
  ASSERT_FALSE(info.read_with_if_match);
  ASSERT_FALSE(info.read_with_if_none_match);
  ASSERT_FALSE(info.read_with_if_modified_since);
  ASSERT_FALSE(info.read_with_if_unmodified_since);
  opendal::ReadOptions version;
  version.version = "version";
  opendal::ReadOptions if_match;
  if_match.if_match = "etag";
  opendal::ReadOptions if_none_match;
  if_none_match.if_none_match = "etag";
  opendal::ReadOptions if_modified_since;
  if_modified_since.if_modified_since = std::chrono::system_clock::now();
  opendal::ReadOptions if_unmodified_since;
  if_unmodified_since.if_unmodified_since = std::chrono::system_clock::now();
  const std::pair<std::string, opendal::ReadOptions> cases[] = {
      {"version", version},
      {"if_match", if_match},
      {"if_none_match", if_none_match},
      {"if_modified_since", if_modified_since},
      {"if_unmodified_since", if_unmodified_since},
  };
  for (const auto &item : cases) {
    for (const auto &range :
         {opendal::ReadRange::Full(), opendal::ReadRange::Range(0, 0)}) {
      for (const char *path : {"read_errors", "read_errors_missing"}) {
        auto options = item.second;
        options.range = range;
        EXPECT_THAT([&] { op.Read(path, options); },
                    ThrowsMessage<std::exception>(AllOf(
                        StartsWith("Unsupported"),
                        HasSubstr("with the arguments " + item.first + "."))))
            << item.first << " on " << path << " with range type "
            << static_cast<int>(range.type);
      }
    }
  }
}

TEST(OptionsTest, ReaderOptionsPositionalInitializerReachesBridge) {
  const std::chrono::system_clock::time_point modified{
      std::chrono::seconds{1700000000} + std::chrono::microseconds{250}};
  const std::chrono::system_clock::time_point unmodified{
      std::chrono::microseconds{-1}};
  // Every member in the order `data_structure.hpp` declared them before
  // `ReaderOptions` was generated.
  const opendal::ReaderOptions options{
      /*version=*/"version",
      /*if_match=*/"if_match",
      /*if_none_match=*/"if_none_match",
      /*if_modified_since=*/modified,
      /*if_unmodified_since=*/unmodified,
      /*content_length_hint=*/std::uint64_t{42},
      /*concurrent=*/4,
      /*chunk=*/16,
      /*gap=*/32,
      /*prefetch=*/8,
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
  EXPECT_TRUE(ffi.content_length_hint.has_value);
  EXPECT_EQ(ffi.content_length_hint.value, std::uint64_t{42});
  EXPECT_EQ(ffi.concurrent, std::size_t{4});
  EXPECT_TRUE(ffi.chunk.has_value);
  EXPECT_EQ(ffi.chunk.value, std::size_t{16});
  EXPECT_TRUE(ffi.gap.has_value);
  EXPECT_EQ(ffi.gap.value, std::size_t{32});
  EXPECT_EQ(ffi.prefetch, std::size_t{8});
}

TEST(OptionsTest, ReaderOptionsStructuredBindingsKeepMemberOrder) {
  opendal::ReaderOptions options;
  auto &[version, if_match, if_none_match, if_modified_since,
         if_unmodified_since, content_length_hint, concurrent, chunk, gap,
         prefetch] = options;

  EXPECT_EQ(&version, &options.version);
  EXPECT_EQ(&if_match, &options.if_match);
  EXPECT_EQ(&if_none_match, &options.if_none_match);
  EXPECT_EQ(&if_modified_since, &options.if_modified_since);
  EXPECT_EQ(&if_unmodified_since, &options.if_unmodified_since);
  EXPECT_EQ(&content_length_hint, &options.content_length_hint);
  EXPECT_EQ(&concurrent, &options.concurrent);
  EXPECT_EQ(&chunk, &options.chunk);
  EXPECT_EQ(&gap, &options.gap);
  EXPECT_EQ(&prefetch, &options.prefetch);
}

TEST(OptionsTest, DefaultReaderOptionsReachBridgeAbsent) {
  const opendal::ReaderOptions options;

  const auto ffi = opendal::utils::ToFfiOptions(options);

  EXPECT_FALSE(ffi.version.has_value);
  EXPECT_FALSE(ffi.if_match.has_value);
  EXPECT_FALSE(ffi.if_none_match.has_value);
  EXPECT_FALSE(ffi.if_modified_since.has_value);
  EXPECT_FALSE(ffi.if_unmodified_since.has_value);
  EXPECT_FALSE(ffi.content_length_hint.has_value);
  EXPECT_EQ(ffi.concurrent, std::size_t{0});
  EXPECT_FALSE(ffi.chunk.has_value);
  EXPECT_FALSE(ffi.gap.has_value);
  EXPECT_EQ(ffi.prefetch, std::size_t{0});
}

namespace {

// Read `reader` to its end with `opendal::Reader::Read`, `size` bytes at a
// time.
std::string ReadToEnd(opendal::Reader &reader, std::streamsize size = 4096) {
  std::string out;
  std::string buf(static_cast<std::size_t>(size), '\0');
  while (true) {
    const auto n = reader.Read(buf.data(), size);
    if (n == 0) {
      return out;
    }
    out.append(buf.data(), static_cast<std::size_t>(n));
  }
}

class ReaderOptionsTempDir {
 public:
  ReaderOptionsTempDir() {
    static std::atomic<unsigned> next_id{0};
    path_ = std::filesystem::temp_directory_path() /
            ("opendal-cpp-reader-options-" +
             std::to_string(
                 std::chrono::steady_clock::now().time_since_epoch().count()) +
             "-" + std::to_string(next_id.fetch_add(1)));
    std::filesystem::create_directories(path_);
  }

  ~ReaderOptionsTempDir() {
    std::error_code ignored;
    std::filesystem::remove_all(path_, ignored);
  }

  ReaderOptionsTempDir(const ReaderOptionsTempDir &) = delete;
  ReaderOptionsTempDir &operator=(const ReaderOptionsTempDir &) = delete;

  std::string path() const { return path_.string(); }

 private:
  std::filesystem::path path_;
};

}  // namespace

TEST(OptionsTest, ReaderOptionsSucceedOnMemory) {
  opendal::Operator op("memory");
  op.Write("reader_succeed", "0123456789");

  opendal::ReaderOptions content_length_hint;
  content_length_hint.content_length_hint = 10;
  opendal::ReaderOptions concurrent;
  concurrent.chunk = 3;
  concurrent.concurrent = 2;
  concurrent.prefetch = 1;
  opendal::ReaderOptions no_chunk;
  no_chunk.chunk = 0;
  opendal::ReaderOptions gap;
  gap.gap = 0;
  for (const auto &options : {opendal::ReaderOptions{}, content_length_hint,
                              concurrent, no_chunk, gap}) {
    auto reader = op.GetReader("reader_succeed", options);
    EXPECT_EQ(ReadToEnd(reader, 4), "0123456789");
  }

  // `chunk` reaches core: on `memory`, a read that ends past the end of the
  // file fails with `RangeNotSatisfied` only when a chunk starts there, and
  // `0` reads as `std::nullopt` does.
  opendal::ReaderOptions past_end;
  past_end.content_length_hint = 12;
  for (const std::optional<std::size_t> chunk :
       {std::optional<std::size_t>{}, std::optional<std::size_t>{0}}) {
    past_end.chunk = chunk;
    auto reader = op.GetReader("reader_succeed", past_end);
    EXPECT_THAT([&] { ReadToEnd(reader); },
                ::testing::ThrowsMessage<std::exception>(
                    ::testing::StartsWith("Unexpected")));
  }
  past_end.chunk = 2;
  auto reader = op.GetReader("reader_succeed", past_end);
  EXPECT_THAT([&] { ReadToEnd(reader); },
              ::testing::ThrowsMessage<std::exception>(
                  ::testing::StartsWith("RangeNotSatisfied")));
}

TEST(OptionsTest, ReaderOptionsContentLengthHintSetsReaderLength) {
  opendal::Operator op("memory");
  op.Write("reader_hint", "0123456789");

  // The reader takes the hint as the file length.
  opendal::ReaderOptions shorter;
  shorter.content_length_hint = 4;
  auto reader = op.GetReader("reader_hint", shorter);
  EXPECT_EQ(ReadToEnd(reader, 3), "0123");
  EXPECT_EQ(reader.Seek(0, std::ios_base::end), std::streampos{4});
  EXPECT_EQ(reader.Seek(-2, std::ios_base::end), std::streampos{2});
  EXPECT_EQ(ReadToEnd(reader), "23");
  // `ReadAt` ignores the hint and reads the range it is given.
  char range[6];
  EXPECT_EQ(reader.ReadAt(range, sizeof(range), 4), 6);
  EXPECT_EQ(std::string(range, sizeof(range)), "456789");

  // A larger hint fails the read that reaches past the end of the file.
  opendal::ReaderOptions longer;
  longer.content_length_hint = 12;
  auto past_end = op.GetReader("reader_hint", longer);
  EXPECT_EQ(past_end.Seek(0, std::ios_base::end), std::streampos{12});
  past_end.Seek(0, std::ios_base::beg);
  char buf[3];
  for (int i = 0; i < 3; i++) {
    EXPECT_EQ(past_end.Read(buf, sizeof(buf)), 3);
  }
  EXPECT_THROW(past_end.Read(buf, sizeof(buf)), std::exception);

  // Without the hint, the reader takes the length from its stat.
  auto stat = op.GetReader("reader_hint", opendal::ReaderOptions{});
  EXPECT_EQ(stat.Seek(0, std::ios_base::end), std::streampos{10});
}

TEST(OptionsTest, ReaderOptionsErrorsStartWithErrorKind) {
  using ::testing::AllOf;
  using ::testing::HasSubstr;
  using ::testing::StartsWith;
  using ::testing::ThrowsMessage;

  opendal::Operator op("memory");
  op.Write("reader_errors", "hello");

  // Without `content_length_hint`, `GetReader` stats the file, so a missing
  // file fails `GetReader` with `NotFound`. With it, the first read does.
  EXPECT_THAT(
      [&] { op.GetReader("reader_errors_missing", opendal::ReaderOptions{}); },
      ThrowsMessage<std::exception>(
          AllOf(StartsWith("NotFound"), HasSubstr(" at stat"))));
  opendal::ReaderOptions hint;
  hint.content_length_hint = 5;
  auto missing = op.GetReader("reader_errors_missing", hint);
  EXPECT_THAT([&] { ReadToEnd(missing); },
              ThrowsMessage<std::exception>(StartsWith("NotFound")));
  // A `Read` at the hint does not reach storage, so it returns 0 instead,
  // while `ReadAt` still fails.
  char buf[4];
  missing.Seek(5, std::ios_base::beg);
  EXPECT_EQ(missing.Read(buf, sizeof(buf)), 0);
  opendal::ReaderOptions zero;
  zero.content_length_hint = 0;
  auto empty = op.GetReader("reader_errors_missing", zero);
  EXPECT_EQ(empty.Read(buf, sizeof(buf)), 0);
  EXPECT_THAT([&] { empty.ReadAt(buf, sizeof(buf), 0); },
              ThrowsMessage<std::exception>(StartsWith("NotFound")));

  // The memory service advertises none of these conditions for stat or read.
  // Without the hint, the stat rejects each one; with it, creating the reader
  // does. Neither looks for the file.
  const auto info = op.Info();
  ASSERT_FALSE(info.stat_with_version || info.read_with_version);
  ASSERT_FALSE(info.stat_with_if_match || info.read_with_if_match);
  ASSERT_FALSE(info.stat_with_if_none_match || info.read_with_if_none_match);
  ASSERT_FALSE(info.stat_with_if_modified_since ||
               info.read_with_if_modified_since);
  ASSERT_FALSE(info.stat_with_if_unmodified_since ||
               info.read_with_if_unmodified_since);
  opendal::ReaderOptions version;
  version.version = "version";
  opendal::ReaderOptions if_match;
  if_match.if_match = "etag";
  opendal::ReaderOptions if_none_match;
  if_none_match.if_none_match = "etag";
  opendal::ReaderOptions if_modified_since;
  if_modified_since.if_modified_since = std::chrono::system_clock::now();
  opendal::ReaderOptions if_unmodified_since;
  if_unmodified_since.if_unmodified_since = std::chrono::system_clock::now();
  const std::pair<std::string, opendal::ReaderOptions> cases[] = {
      {"version", version},
      {"if_match", if_match},
      {"if_none_match", if_none_match},
      {"if_modified_since", if_modified_since},
      {"if_unmodified_since", if_unmodified_since},
  };
  for (const auto &item : cases) {
    for (const bool with_hint : {false, true}) {
      for (const char *path : {"reader_errors", "reader_errors_missing"}) {
        auto options = item.second;
        if (with_hint) {
          options.content_length_hint = 5;
        }
        const std::string operation = with_hint ? "read" : "stat";
        EXPECT_THAT([&] { op.GetReader(path, options); },
                    ThrowsMessage<std::exception>(AllOf(
                        StartsWith("Unsupported"),
                        HasSubstr("operation " + operation +
                                  " with the arguments " + item.first + "."))))
            << item.first << " on " << path << " with hint " << with_hint;
      }
    }
  }
}

TEST(OptionsTest, ReaderOptionsStatNeedsStatCapabilityOnFs) {
  using ::testing::AllOf;
  using ::testing::HasSubstr;
  using ::testing::StartsWith;
  using ::testing::ThrowsMessage;

  ReaderOptionsTempDir dir;
  opendal::Operator op("fs", {{"root", dir.path()}});
  op.Write("reader_fs", "0123456789");

  // `fs` reads with `if_modified_since` but cannot stat with it.
  const auto info = op.Info();
  ASSERT_TRUE(info.read_with_if_modified_since);
  ASSERT_FALSE(info.stat_with_if_modified_since);

  opendal::ReaderOptions past;
  past.if_modified_since =
      std::chrono::system_clock::time_point{std::chrono::seconds{1546300800}};
  for (const char *path : {"reader_fs", "reader_fs_missing"}) {
    EXPECT_THAT([&] { op.GetReader(path, past); },
                ThrowsMessage<std::exception>(
                    AllOf(StartsWith("Unsupported"),
                          HasSubstr("operation stat with the arguments "
                                    "if_modified_since."))))
        << path;
  }

  // With `content_length_hint`, `GetReader` skips the stat, and the condition
  // and a missing file surface when reading.
  past.content_length_hint = 10;
  auto reader = op.GetReader("reader_fs", past);
  EXPECT_EQ(ReadToEnd(reader), "0123456789");
  auto missing = op.GetReader("reader_fs_missing", past);
  EXPECT_THAT([&] { ReadToEnd(missing); },
              ThrowsMessage<std::exception>(StartsWith("NotFound")));
  opendal::ReaderOptions future = past;
  future.if_modified_since =
      std::chrono::system_clock::now() + std::chrono::hours{24};
  auto unmodified = op.GetReader("reader_fs", future);
  EXPECT_THAT([&] { ReadToEnd(unmodified); },
              ThrowsMessage<std::exception>(StartsWith("ConditionNotMatch")));
}
