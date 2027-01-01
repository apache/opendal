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
#include <map>
#include <optional>
#include <string>
#include <system_error>
#include <tuple>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <vector>

#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "opendal.hpp"
#include "utils/options_converter.hpp"

using OptionalString = std::optional<std::string>;
using OptionalTimestamp = std::optional<std::chrono::system_clock::time_point>;

// Omitting `glob` must keep five-member positional initializers warning-free.
#if defined(__GNUC__)
#pragma GCC diagnostic push
#pragma GCC diagnostic error "-Wmissing-field-initializers"
#endif
TEST(OptionsTest, ListOptionsPositionalInitializerReachesBridge) {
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
  EXPECT_EQ(options.glob, std::nullopt);
  EXPECT_FALSE(ffi.glob.has_value);
}
#if defined(__GNUC__)
#pragma GCC diagnostic pop
#endif

TEST(OptionsTest, ListOptionsPositionalGlobReachesBridge) {
  const opendal::ListOptions options{16,    "start_after", true,
                                     false, true,          "*.txt"};
  const auto ffi = opendal::utils::ToFfiOptions(options);

  EXPECT_TRUE(ffi.start_after.has_value);
  EXPECT_EQ(std::string(ffi.start_after.value), "start_after");
  EXPECT_TRUE(ffi.glob.has_value);
  EXPECT_EQ(std::string(ffi.glob.value), "*.txt");
}

TEST(OptionsTest, ListOptionsStructuredBindingsKeepMemberOrder) {
  opendal::ListOptions options;
  auto &[limit, start_after, recursive, versions, deleted, glob] = options;

  static_assert(
      std::is_same_v<std::tuple<decltype(limit), decltype(start_after),
                                decltype(recursive), decltype(versions),
                                decltype(deleted), decltype(glob)>,
                     std::tuple<std::optional<std::size_t>, OptionalString,
                                bool, bool, bool, OptionalString>>);

  EXPECT_EQ(&limit, &options.limit);
  EXPECT_EQ(&start_after, &options.start_after);
  EXPECT_EQ(&recursive, &options.recursive);
  EXPECT_EQ(&versions, &options.versions);
  EXPECT_EQ(&deleted, &options.deleted);
  EXPECT_EQ(&glob, &options.glob);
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
  EXPECT_FALSE(ffi.glob.has_value);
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

  static_assert(
      std::is_same_v<
          std::tuple<
              decltype(version), decltype(if_match), decltype(if_none_match),
              decltype(if_modified_since), decltype(if_unmodified_since),
              decltype(override_content_type), decltype(override_cache_control),
              decltype(override_content_disposition)>,
          std::tuple<OptionalString, OptionalString, OptionalString,
                     OptionalTimestamp, OptionalTimestamp, OptionalString,
                     OptionalString, OptionalString>>);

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
  // Intentionally omit all five conditions to check the two-member initializer.
#if defined(__GNUC__)
#pragma GCC diagnostic push
#pragma GCC diagnostic error "-Wmissing-field-initializers"
#endif
  const opendal::DeleteOptions positional{"version", true};
#if defined(__GNUC__)
#pragma GCC diagnostic pop
#endif
  const auto partial = opendal::utils::ToFfiOptions(positional);
  EXPECT_TRUE(partial.version.has_value);
  EXPECT_EQ(std::string(partial.version.value), "version");
  EXPECT_TRUE(partial.recursive);
  EXPECT_FALSE(partial.if_match.has_value);
  EXPECT_FALSE(partial.if_none_match.has_value);
  EXPECT_FALSE(partial.if_version_match.has_value);
  EXPECT_FALSE(partial.if_version_not_match.has_value);
  EXPECT_FALSE(partial.if_not_changed.has_value);

  opendal::Metadata snapshot;
  snapshot.version = "snap-v1";
  snapshot.etag = "W/\"weak-etag\"";
  const opendal::DeleteOptions options{
      /*version=*/"version",
      /*recursive=*/true,
      /*if_match=*/"\"match\"",
      /*if_none_match=*/"\"none-match\"",
      /*if_version_match=*/"v1",
      /*if_version_not_match=*/"v2",
      /*if_not_changed=*/snapshot,
  };

  const auto ffi = opendal::utils::ToFfiOptions(options);

  EXPECT_TRUE(ffi.version.has_value);
  EXPECT_EQ(std::string(ffi.version.value), "version");
  EXPECT_TRUE(ffi.recursive);
  EXPECT_TRUE(ffi.if_match.has_value);
  EXPECT_EQ(std::string(ffi.if_match.value), "\"match\"");
  EXPECT_TRUE(ffi.if_none_match.has_value);
  EXPECT_EQ(std::string(ffi.if_none_match.value), "\"none-match\"");
  EXPECT_TRUE(ffi.if_version_match.has_value);
  EXPECT_EQ(std::string(ffi.if_version_match.value), "v1");
  EXPECT_TRUE(ffi.if_version_not_match.has_value);
  EXPECT_EQ(std::string(ffi.if_version_not_match.value), "v2");
  EXPECT_TRUE(ffi.if_not_changed.has_value);
  EXPECT_TRUE(ffi.if_not_changed.version.has_value);
  EXPECT_EQ(std::string(ffi.if_not_changed.version.value), "snap-v1");
  EXPECT_TRUE(ffi.if_not_changed.etag.has_value);
  EXPECT_EQ(std::string(ffi.if_not_changed.etag.value), "W/\"weak-etag\"");
}

TEST(OptionsTest, DeleteOptionsStructuredBindingsKeepMemberOrder) {
  opendal::DeleteOptions options;
  auto &[version, recursive, if_match, if_none_match, if_version_match,
         if_version_not_match, if_not_changed] = options;

  static_assert(
      std::is_same_v<
          std::tuple<decltype(version), decltype(recursive), decltype(if_match),
                     decltype(if_none_match), decltype(if_version_match),
                     decltype(if_version_not_match), decltype(if_not_changed)>,
          std::tuple<OptionalString, bool, OptionalString, OptionalString,
                     OptionalString, OptionalString,
                     std::optional<opendal::Metadata>>>);

  EXPECT_EQ(&version, &options.version);
  EXPECT_EQ(&recursive, &options.recursive);
  EXPECT_EQ(&if_match, &options.if_match);
  EXPECT_EQ(&if_none_match, &options.if_none_match);
  EXPECT_EQ(&if_version_match, &options.if_version_match);
  EXPECT_EQ(&if_version_not_match, &options.if_version_not_match);
  EXPECT_EQ(&if_not_changed, &options.if_not_changed);
}

TEST(OptionsTest, DefaultDeleteOptionsReachBridgeAbsent) {
  const opendal::DeleteOptions options;

  const auto ffi = opendal::utils::ToFfiOptions(options);

  EXPECT_FALSE(ffi.version.has_value);
  EXPECT_FALSE(ffi.recursive);
  EXPECT_FALSE(ffi.if_match.has_value);
  EXPECT_FALSE(ffi.if_none_match.has_value);
  EXPECT_FALSE(ffi.if_version_match.has_value);
  EXPECT_FALSE(ffi.if_version_not_match.has_value);
  EXPECT_FALSE(ffi.if_not_changed.has_value);
  EXPECT_FALSE(ffi.if_not_changed.version.has_value);
  EXPECT_FALSE(ffi.if_not_changed.etag.has_value);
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
  op.Write("a", "single");
  op.Remove("a");
  EXPECT_FALSE(op.Exists("a"));
  EXPECT_EQ(op.Read("a/x"), "x");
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
  EXPECT_EQ(op.Read("ab/z"), "z");

  // The bare path also removes the exact object, preserving siblings.
  write_tree();
  op.Write("a", "single");
  op.Remove("a", recursive);
  EXPECT_FALSE(op.Exists("a"));
  EXPECT_FALSE(op.Exists("a/x"));
  EXPECT_FALSE(op.Exists("a/sub/y"));
  EXPECT_TRUE(op.Exists("ab/z"));
}

namespace {

template <typename Remover>
void ExpectDeleteConditionErrorsOnMemory(Remover &remover, const char *path) {
  const auto check = [&](const char *condition,
                         const opendal::DeleteOptions &options,
                         const char *kind) {
    EXPECT_THAT(
        [&] { remover.Remove(path, options); },
        ::testing::ThrowsMessage<std::exception>(::testing::StartsWith(kind)))
        << condition;
  };

  opendal::DeleteOptions match;
  match.if_match = "\"etag\"";
  check("if_match", match, "Unsupported");

  opendal::DeleteOptions none_match;
  none_match.if_none_match = "\"etag\"";
  check("if_none_match", none_match, "Unsupported");

  opendal::DeleteOptions version_match;
  version_match.if_version_match = "v1";
  check("if_version_match", version_match, "Unsupported");

  opendal::DeleteOptions version_not_match;
  version_not_match.if_version_not_match = "v1";
  check("if_version_not_match", version_not_match, "Unsupported");

  opendal::DeleteOptions unchanged;
  unchanged.if_not_changed = opendal::Metadata{};
  check("empty snapshot", unchanged, "ConfigInvalid");
  unchanged.if_not_changed->etag = "W/\"weak\"";
  check("weak ETag", unchanged, "ConfigInvalid");
  unchanged.if_not_changed->etag = "\"etag\"";
  check("strong ETag", unchanged, "Unsupported");
  unchanged.if_not_changed->etag.reset();
  unchanged.if_not_changed->version = "v1";
  check("version", unchanged, "Unsupported");

  // Core rejects conflicting equality conditions before checking capabilities.
  match.if_not_changed = opendal::Metadata{};
  match.if_not_changed->etag = "\"other\"";
  check("conflicting if_match", match, "ConditionNotMatch");
  unchanged.if_version_match = "v2";
  check("conflicting if_version_match", unchanged, "ConditionNotMatch");
}

}  // namespace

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

  ExpectDeleteConditionErrorsOnMemory(op, "delete_errors");
  EXPECT_EQ(op.Read("delete_errors"), "hello");
}

#if defined(__GNUC__)
#pragma GCC diagnostic push
#pragma GCC diagnostic error "-Wmissing-field-initializers"
#endif
TEST(OptionsTest, ReadOptionsPositionalInitializerReachesBridge) {
  const std::chrono::system_clock::time_point modified{
      std::chrono::seconds{1700000000} + std::chrono::microseconds{250}};
  const std::chrono::system_clock::time_point unmodified{
      std::chrono::microseconds{-1}};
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
  EXPECT_TRUE(ffi.override_content_type.has_value);
  EXPECT_EQ(std::string(ffi.override_content_type.value),
            "override_content_type");
  EXPECT_TRUE(ffi.override_cache_control.has_value);
  EXPECT_EQ(std::string(ffi.override_cache_control.value),
            "override_cache_control");
  EXPECT_TRUE(ffi.override_content_disposition.has_value);
  EXPECT_EQ(std::string(ffi.override_content_disposition.value),
            "override_content_disposition");
  EXPECT_FALSE(ffi.limit.has_value);
  EXPECT_FALSE(ffi.if_version_match.has_value);
  EXPECT_FALSE(ffi.if_version_not_match.has_value);
}
#if defined(__GNUC__)
#pragma GCC diagnostic pop
#endif

TEST(OptionsTest, ReadOptionsPositionalFieldsFollowOverrides) {
  const opendal::ReadOptions options{
      /*range=*/opendal::ReadRange::Full(),
      /*version=*/{},
      /*if_match=*/{},
      /*if_none_match=*/{},
      /*if_modified_since=*/{},
      /*if_unmodified_since=*/{},
      /*content_length_hint=*/{},
      /*concurrent=*/0,
      /*chunk=*/{},
      /*override_content_type=*/{},
      /*override_cache_control=*/{},
      /*override_content_disposition=*/"inline",
      /*limit=*/std::uint64_t{1} << 40,
      /*if_version_match=*/"v1",
      /*if_version_not_match=*/"v2",
  };

  const auto ffi = opendal::utils::ToFfiOptions(options);
  ASSERT_TRUE(ffi.limit.has_value);
  EXPECT_EQ(ffi.limit.value, std::uint64_t{1} << 40);
  ASSERT_TRUE(ffi.if_version_match.has_value);
  EXPECT_EQ(std::string(ffi.if_version_match.value), "v1");
  ASSERT_TRUE(ffi.if_version_not_match.has_value);
  EXPECT_EQ(std::string(ffi.if_version_not_match.value), "v2");
}

TEST(OptionsTest, ReadOptionsStructuredBindingsKeepMemberOrder) {
  opendal::ReadOptions options;
  auto &[range, version, if_match, if_none_match, if_modified_since,
         if_unmodified_since, content_length_hint, concurrent, chunk,
         override_content_type, override_cache_control,
         override_content_disposition, limit, if_version_match,
         if_version_not_match] = options;

  static_assert(
      std::is_same_v<
          std::tuple<decltype(range), decltype(version), decltype(if_match),
                     decltype(if_none_match), decltype(if_modified_since),
                     decltype(if_unmodified_since),
                     decltype(content_length_hint), decltype(concurrent),
                     decltype(chunk), decltype(override_content_type),
                     decltype(override_cache_control),
                     decltype(override_content_disposition), decltype(limit),
                     decltype(if_version_match), decltype(if_version_not_match)>,
          std::tuple<opendal::ReadRange, OptionalString, OptionalString,
                     OptionalString, OptionalTimestamp, OptionalTimestamp,
                     std::optional<std::uint64_t>, std::size_t,
                     std::optional<std::size_t>, OptionalString, OptionalString,
                     OptionalString, std::optional<std::uint64_t>,
                     OptionalString, OptionalString>>);

  EXPECT_EQ(&range, &options.range);
  EXPECT_EQ(&version, &options.version);
  EXPECT_EQ(&if_match, &options.if_match);
  EXPECT_EQ(&if_none_match, &options.if_none_match);
  EXPECT_EQ(&if_modified_since, &options.if_modified_since);
  EXPECT_EQ(&if_unmodified_since, &options.if_unmodified_since);
  EXPECT_EQ(&content_length_hint, &options.content_length_hint);
  EXPECT_EQ(&concurrent, &options.concurrent);
  EXPECT_EQ(&chunk, &options.chunk);
  EXPECT_EQ(&override_content_type, &options.override_content_type);
  EXPECT_EQ(&override_cache_control, &options.override_cache_control);
  EXPECT_EQ(&override_content_disposition,
            &options.override_content_disposition);
  EXPECT_EQ(&limit, &options.limit);
  EXPECT_EQ(&if_version_match, &options.if_version_match);
  EXPECT_EQ(&if_version_not_match, &options.if_version_not_match);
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
  EXPECT_FALSE(ffi.override_content_type.has_value);
  EXPECT_FALSE(ffi.override_cache_control.has_value);
  EXPECT_FALSE(ffi.override_content_disposition.has_value);
  EXPECT_FALSE(ffi.limit.has_value);
  EXPECT_FALSE(ffi.if_version_match.has_value);
  EXPECT_FALSE(ffi.if_version_not_match.has_value);
}

TEST(OptionsTest, ReadRangeKeepsPublicLayout) {
  using Range = opendal::ReadRange;
  using Type = Range::Type;
  static_assert(std::is_same_v<std::underlying_type_t<Type>, std::uint8_t>);
  static_assert(!std::is_convertible_v<Type, std::uint8_t>);
  static_assert(static_cast<std::uint8_t>(Type::FULL) == 0);
  static_assert(static_cast<std::uint8_t>(Type::OFFSET) == 1);
  static_assert(static_cast<std::uint8_t>(Type::RANGE) == 2);
  static_assert(static_cast<std::uint8_t>(Type::SUFFIX) == 3);
  static_assert(std::is_same_v<decltype(&Range::Full), Range (*)()>);
  static_assert(
      std::is_same_v<decltype(&Range::Offset), Range (*)(std::uint64_t)>);
  static_assert(std::is_same_v<decltype(&Range::Range),
                               Range (*)(std::uint64_t, std::uint64_t)>);
  static_assert(
      std::is_same_v<decltype(&Range::Suffix), Range (*)(std::uint64_t)>);

  Range range;
  auto &[type, start, end] = range;
  static_assert(std::is_same_v<decltype(type), Type>);
  static_assert(std::is_same_v<decltype(start), std::uint64_t>);
  static_assert(std::is_same_v<decltype(end), std::uint64_t>);
  EXPECT_EQ(&type, &range.type);
  EXPECT_EQ(&start, &range.start);
  EXPECT_EQ(&end, &range.end);

  const auto full = Range::Full();
  EXPECT_EQ(full.type, Type::FULL);
  EXPECT_EQ(full.start, std::uint64_t{0});
  EXPECT_EQ(full.end, std::uint64_t{0});
  EXPECT_EQ(Range::Offset(7).end, std::uint64_t{0});
  EXPECT_EQ(Range::Suffix(2).start, std::uint64_t{0});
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
  opendal::ReadOptions overrides;
  overrides.override_content_type = "text/plain";
  overrides.override_cache_control = "no-cache";
  overrides.override_content_disposition = "attachment";
  for (const auto &options : {content_length_hint, concurrent, overrides}) {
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

#if defined(__GNUC__)
#pragma GCC diagnostic push
#pragma GCC diagnostic error "-Wmissing-field-initializers"
#endif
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
  EXPECT_EQ(ffi.prefetch, std::size_t{8});
  EXPECT_FALSE(ffi.if_version_match.has_value);
  EXPECT_FALSE(ffi.if_version_not_match.has_value);
}
#if defined(__GNUC__)
#pragma GCC diagnostic pop
#endif

TEST(OptionsTest, ReaderVersionConditionsReachBridge) {
  opendal::ReaderOptions options;
  options.if_version_match = "v1";
  options.if_version_not_match = "v2";
  const auto ffi = opendal::utils::ToFfiOptions(options);
  ASSERT_TRUE(ffi.if_version_match.has_value);
  EXPECT_EQ(std::string(ffi.if_version_match.value), "v1");
  ASSERT_TRUE(ffi.if_version_not_match.has_value);
  EXPECT_EQ(std::string(ffi.if_version_not_match.value), "v2");
}

TEST(OptionsTest, ReaderOptionsStructuredBindingsKeepMemberOrder) {
  opendal::ReaderOptions options;
  auto &[version, if_match, if_none_match, if_modified_since,
         if_unmodified_since, content_length_hint, concurrent, chunk, prefetch,
         if_version_match, if_version_not_match] = options;

  static_assert(
      std::is_same_v<
          std::tuple<
              decltype(version), decltype(if_match), decltype(if_none_match),
              decltype(if_modified_since), decltype(if_unmodified_since),
              decltype(content_length_hint), decltype(concurrent),
              decltype(chunk), decltype(prefetch), decltype(if_version_match),
              decltype(if_version_not_match)>,
          std::tuple<OptionalString, OptionalString, OptionalString,
                     OptionalTimestamp, OptionalTimestamp,
                     std::optional<std::uint64_t>, std::size_t,
                     std::optional<std::size_t>, std::size_t, OptionalString,
                     OptionalString>>);

  EXPECT_EQ(&version, &options.version);
  EXPECT_EQ(&if_match, &options.if_match);
  EXPECT_EQ(&if_none_match, &options.if_none_match);
  EXPECT_EQ(&if_modified_since, &options.if_modified_since);
  EXPECT_EQ(&if_unmodified_since, &options.if_unmodified_since);
  EXPECT_EQ(&content_length_hint, &options.content_length_hint);
  EXPECT_EQ(&concurrent, &options.concurrent);
  EXPECT_EQ(&chunk, &options.chunk);
  EXPECT_EQ(&prefetch, &options.prefetch);
  EXPECT_EQ(&if_version_match, &options.if_version_match);
  EXPECT_EQ(&if_version_not_match, &options.if_version_not_match);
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
  EXPECT_EQ(ffi.prefetch, std::size_t{0});
  EXPECT_FALSE(ffi.if_version_match.has_value);
  EXPECT_FALSE(ffi.if_version_not_match.has_value);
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

TEST(OptionsTest, GetReaderRejectsDirectoriesOnFs) {
  using ::testing::StartsWith;
  using ::testing::ThrowsMessage;

  ReaderOptionsTempDir dir;
  opendal::Operator op("fs", {{"root", dir.path()}});
  op.CreateDir("d/");
  op.Write("d/file", "x");
  op.CreateDir("empty_dir/");

  for (const char *path : {"d", "empty_dir"}) {
    EXPECT_THAT([&] { op.Read(path); },
                ThrowsMessage<std::exception>(StartsWith("IsADirectory")))
        << path;
    EXPECT_THAT([&] { op.GetReader(path); },
                ThrowsMessage<std::exception>(StartsWith("IsADirectory")))
        << path;
    EXPECT_THAT([&] { op.GetReader(path, opendal::ReaderOptions{}); },
                ThrowsMessage<std::exception>(StartsWith("IsADirectory")))
        << path;
  }

  op.Write("empty_file", "");
  auto reader = op.GetReader("empty_file");
  EXPECT_EQ(ReadToEnd(reader), "");

  auto options_reader = op.GetReader("empty_file", opendal::ReaderOptions{});
  EXPECT_EQ(ReadToEnd(options_reader), "");
}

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
  for (const auto &options :
       {opendal::ReaderOptions{}, content_length_hint, concurrent, no_chunk}) {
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
  ASSERT_FALSE(info.stat_with_if_version_match ||
               info.read_with_if_version_match);
  ASSERT_FALSE(info.stat_with_if_version_not_match ||
               info.read_with_if_version_not_match);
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
  opendal::ReaderOptions if_version_match;
  if_version_match.if_version_match = "v1";
  opendal::ReaderOptions if_version_not_match;
  if_version_not_match.if_version_not_match = "v1";
  opendal::ReaderOptions if_modified_since;
  if_modified_since.if_modified_since = std::chrono::system_clock::now();
  opendal::ReaderOptions if_unmodified_since;
  if_unmodified_since.if_unmodified_since = std::chrono::system_clock::now();
  const std::pair<std::string, opendal::ReaderOptions> cases[] = {
      {"version", version},
      {"if_match", if_match},
      {"if_none_match", if_none_match},
      {"if_version_match", if_version_match},
      {"if_version_not_match", if_version_not_match},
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

#if defined(__GNUC__)
#pragma GCC diagnostic push
#pragma GCC diagnostic error "-Wmissing-field-initializers"
#endif
TEST(OptionsTest, WriteOptionsPositionalInitializerReachesBridge) {
  const opendal::WriteOptions options{
      /*append=*/true,
      /*cache_control=*/"cache_control",
      /*content_type=*/"content_type",
      /*content_disposition=*/"content_disposition",
      /*content_encoding=*/"content_encoding",
      /*user_metadata=*/
      std::unordered_map<std::string, std::string>{{"owner", "cpp"},
                                                   {"Key", "Value"}},
      /*if_match=*/"if_match",
      /*if_none_match=*/"if_none_match",
      /*if_not_exists=*/true,
      /*concurrent=*/4,
      /*chunk=*/16,
  };

  const auto ffi = opendal::utils::ToFfiOptions(options);

  EXPECT_TRUE(ffi.append);
  EXPECT_TRUE(ffi.cache_control.has_value);
  EXPECT_EQ(std::string(ffi.cache_control.value), "cache_control");
  EXPECT_TRUE(ffi.content_type.has_value);
  EXPECT_EQ(std::string(ffi.content_type.value), "content_type");
  EXPECT_TRUE(ffi.content_disposition.has_value);
  EXPECT_EQ(std::string(ffi.content_disposition.value), "content_disposition");
  EXPECT_TRUE(ffi.content_encoding.has_value);
  EXPECT_EQ(std::string(ffi.content_encoding.value), "content_encoding");
  EXPECT_TRUE(ffi.user_metadata.has_value);
  std::map<std::string, std::string> user_metadata;
  for (const auto &entry : ffi.user_metadata.value) {
    user_metadata.emplace(std::string(entry.key), std::string(entry.value));
  }
  const std::map<std::string, std::string> expected{{"owner", "cpp"},
                                                    {"Key", "Value"}};
  EXPECT_EQ(user_metadata, expected);
  EXPECT_EQ(ffi.user_metadata.value.size(), expected.size());
  EXPECT_TRUE(ffi.if_match.has_value);
  EXPECT_EQ(std::string(ffi.if_match.value), "if_match");
  EXPECT_TRUE(ffi.if_none_match.has_value);
  EXPECT_EQ(std::string(ffi.if_none_match.value), "if_none_match");
  EXPECT_TRUE(ffi.if_not_exists);
  EXPECT_EQ(ffi.concurrent, std::size_t{4});
  EXPECT_TRUE(ffi.chunk.has_value);
  EXPECT_EQ(ffi.chunk.value, std::size_t{16});
  EXPECT_EQ(options.checksum, std::nullopt);
  EXPECT_FALSE(ffi.checksum.has_value);
  EXPECT_EQ(options.content_language, std::nullopt);
  EXPECT_FALSE(ffi.content_language.has_value);
}

TEST(OptionsTest, WriteOptionsChecksumFollowsChunk) {
  const opendal::Checksum checksum{"crc32c", {0xff, 0x00, 0x01, 0x80}};
  const opendal::WriteOptions options{
      /*append=*/false,
      /*cache_control=*/{},
      /*content_type=*/{},
      /*content_disposition=*/{},
      /*content_encoding=*/{},
      /*user_metadata=*/{},
      /*if_match=*/{},
      /*if_none_match=*/{},
      /*if_not_exists=*/false,
      /*concurrent=*/1,
      /*chunk=*/16,
      /*checksum=*/opendal::WriteChecksum::Expected(checksum),
  };

  const auto ffi = opendal::utils::ToFfiOptions(options);
  ASSERT_TRUE(ffi.chunk.has_value);
  EXPECT_EQ(ffi.chunk.value, std::size_t{16});
  ASSERT_TRUE(ffi.checksum.has_value);
  EXPECT_EQ(ffi.checksum.kind, 2);
  EXPECT_EQ(std::string(ffi.checksum.algorithm), checksum.algorithm);
  EXPECT_EQ(std::vector<std::uint8_t>(ffi.checksum.digest.begin(),
                                      ffi.checksum.digest.end()),
            checksum.digest);
  EXPECT_EQ(options.content_language, std::nullopt);
  EXPECT_FALSE(ffi.content_language.has_value);
}
#if defined(__GNUC__)
#pragma GCC diagnostic pop
#endif

TEST(OptionsTest, WriteOptionsContentLanguageFollowsChecksum) {
  const opendal::WriteOptions options{
      /*append=*/false,
      /*cache_control=*/{},
      /*content_type=*/{},
      /*content_disposition=*/{},
      /*content_encoding=*/{},
      /*user_metadata=*/{},
      /*if_match=*/{},
      /*if_none_match=*/{},
      /*if_not_exists=*/false,
      /*concurrent=*/1,
      /*chunk=*/16,
      /*checksum=*/opendal::WriteChecksum::Any(),
      /*content_language=*/"fr-CA, en",
  };

  const auto ffi = opendal::utils::ToFfiOptions(options);
  ASSERT_TRUE(ffi.checksum.has_value);
  EXPECT_EQ(ffi.checksum.kind, 0);
  ASSERT_TRUE(ffi.content_language.has_value);
  EXPECT_EQ(std::string(ffi.content_language.value), "fr-CA, en");
}

TEST(OptionsTest, WriteOptionsStructuredBindingsKeepMemberOrder) {
  opendal::WriteOptions options;
  auto &[append, cache_control, content_type, content_disposition,
         content_encoding, user_metadata, if_match, if_none_match,
         if_not_exists, concurrent, chunk, checksum, content_language] = options;

  static_assert(
      std::is_same_v<
          std::tuple<decltype(append), decltype(cache_control),
                     decltype(content_type), decltype(content_disposition),
                     decltype(content_encoding), decltype(user_metadata),
                     decltype(if_match), decltype(if_none_match),
                     decltype(if_not_exists), decltype(concurrent),
                     decltype(chunk), decltype(checksum),
                     decltype(content_language)>,
          std::tuple<
              bool, OptionalString, OptionalString, OptionalString,
              OptionalString,
              std::optional<std::unordered_map<std::string, std::string>>,
              OptionalString, OptionalString, bool, std::size_t,
              std::optional<std::size_t>,
              std::optional<opendal::WriteChecksum>, OptionalString>>);

  EXPECT_EQ(&append, &options.append);
  EXPECT_EQ(&cache_control, &options.cache_control);
  EXPECT_EQ(&content_type, &options.content_type);
  EXPECT_EQ(&content_disposition, &options.content_disposition);
  EXPECT_EQ(&content_encoding, &options.content_encoding);
  EXPECT_EQ(&user_metadata, &options.user_metadata);
  EXPECT_EQ(&if_match, &options.if_match);
  EXPECT_EQ(&if_none_match, &options.if_none_match);
  EXPECT_EQ(&if_not_exists, &options.if_not_exists);
  EXPECT_EQ(&concurrent, &options.concurrent);
  EXPECT_EQ(&chunk, &options.chunk);
  EXPECT_EQ(&checksum, &options.checksum);
  EXPECT_EQ(&content_language, &options.content_language);
}

TEST(OptionsTest, DefaultWriteOptionsReachBridgeAbsent) {
  const opendal::WriteOptions options;

  const auto ffi = opendal::utils::ToFfiOptions(options);

  EXPECT_FALSE(ffi.append);
  EXPECT_FALSE(ffi.cache_control.has_value);
  EXPECT_FALSE(ffi.content_type.has_value);
  EXPECT_FALSE(ffi.content_disposition.has_value);
  EXPECT_FALSE(ffi.content_encoding.has_value);
  EXPECT_FALSE(ffi.user_metadata.has_value);
  EXPECT_TRUE(ffi.user_metadata.value.empty());
  EXPECT_FALSE(ffi.if_match.has_value);
  EXPECT_FALSE(ffi.if_none_match.has_value);
  EXPECT_FALSE(ffi.if_not_exists);
  EXPECT_EQ(ffi.concurrent, std::size_t{0});
  EXPECT_FALSE(ffi.chunk.has_value);
  EXPECT_EQ(options.checksum, std::nullopt);
  EXPECT_FALSE(ffi.checksum.has_value);
  EXPECT_EQ(options.content_language, std::nullopt);
  EXPECT_FALSE(ffi.content_language.has_value);
}

TEST(OptionsTest, WriteChecksumErrorsOnMemory) {
  using opendal::WriteChecksum;
  using ::testing::StartsWith;
  using ::testing::ThrowsMessage;

  opendal::Operator op("memory");
  ASSERT_FALSE(op.Info().write_with_checksum);
  const std::pair<WriteChecksum, const char *> cases[] = {
      {WriteChecksum::Any(), "Unsupported"},
      {WriteChecksum::Algorithm("crc32c"), "Unsupported"},
      {WriteChecksum::Expected("crc32c", {0xe3, 0x06, 0x92, 0x83}),
       "Unsupported"},
      {WriteChecksum::Algorithm("bogus"), "ConfigInvalid"},
      {WriteChecksum::Algorithm("\xff"), "ConfigInvalid"},
      {WriteChecksum::Expected("crc32c", {1, 2}), "ConfigInvalid"},
      {WriteChecksum{static_cast<WriteChecksum::Type>(3), {}, {}},
       "ConfigInvalid"},
  };
  for (const auto &[checksum, kind] : cases) {
    SCOPED_TRACE(checksum.algorithm);
    opendal::WriteOptions options;
    options.checksum = checksum;
    const auto error = ThrowsMessage<std::exception>(StartsWith(kind));
    EXPECT_THAT([&] { op.Write("checksum", "123456789", options); }, error);
    EXPECT_THAT([&] { op.GetWriter("checksum", options); }, error);
  }
  EXPECT_FALSE(op.Exists("checksum"));
}

TEST(OptionsTest, WriteOptionsSucceedOnMemory) {
  opendal::Operator op("memory");

  opendal::WriteOptions headers;
  headers.cache_control = "max-age=60";
  headers.content_type = "text/plain";
  headers.content_disposition = "inline";
  headers.content_encoding = "identity";
  headers.user_metadata =
      std::unordered_map<std::string, std::string>{{"owner", "cpp"}};
  opendal::WriteOptions if_not_exists;
  if_not_exists.if_not_exists = true;
  opendal::WriteOptions chunked;
  chunked.concurrent = 2;
  chunked.chunk = 3;
  opendal::WriteOptions no_chunk;
  no_chunk.concurrent = 2;
  no_chunk.chunk = 0;
  const std::pair<std::string, opendal::WriteOptions> cases[] = {
      {"default", opendal::WriteOptions{}},
      {"headers", headers},
      {"if_not_exists", if_not_exists},
      {"chunked", chunked},
      {"no_chunk", no_chunk},
  };
  for (const auto &item : cases) {
    op.Write("write_" + item.first, "0123456789", item.second);
    auto writer = op.GetWriter("writer_" + item.first, item.second);
    writer.Write("01234");
    writer.Write("56789");
    writer.Close();
    for (const auto &path : {"write_" + item.first, "writer_" + item.first}) {
      EXPECT_EQ(op.Read(path), "0123456789") << path;
    }
  }

  for (const auto &path : {"write_headers", "writer_headers"}) {
    const auto metadata = op.Stat(path);
    EXPECT_EQ(metadata.cache_control, "max-age=60") << path;
    EXPECT_EQ(metadata.content_type, "text/plain") << path;
    EXPECT_EQ(metadata.content_disposition, "inline") << path;
    EXPECT_EQ(metadata.content_encoding, "identity") << path;
    const std::unordered_map<std::string, std::string> expected{
        {"owner", "cpp"}};
    EXPECT_EQ(metadata.user_metadata, expected) << path;
  }

  // On `memory`, an empty map stays a set value, while `std::nullopt` sets
  // no user metadata.
  opendal::WriteOptions empty;
  empty.user_metadata = std::unordered_map<std::string, std::string>{};
  op.Write("write_empty_metadata", "data", empty);
  const auto empty_metadata = op.Stat("write_empty_metadata").user_metadata;
  ASSERT_TRUE(empty_metadata.has_value());
  EXPECT_TRUE(empty_metadata->empty());
  EXPECT_EQ(op.Stat("write_default").user_metadata, std::nullopt);
}

TEST(OptionsTest, WriteOptionsErrorsStartWithErrorKind) {
  using ::testing::AllOf;
  using ::testing::HasSubstr;
  using ::testing::StartsWith;
  using ::testing::ThrowsMessage;

  opendal::Operator op("memory");
  op.Write("write_errors", "hello");

  // `memory` supports none of these, so each one fails before the write
  // reaches storage.
  const auto info = op.Info();
  ASSERT_FALSE(info.write_can_append);
  ASSERT_FALSE(info.write_with_if_match);
  ASSERT_FALSE(info.write_with_if_none_match);
  opendal::WriteOptions append;
  append.append = true;
  opendal::WriteOptions if_match;
  if_match.if_match = "\"etag\"";
  opendal::WriteOptions if_none_match;
  if_none_match.if_none_match = "\"etag\"";
  const std::pair<std::string, opendal::WriteOptions> cases[] = {
      {"append", append},
      {"if_match", if_match},
      {"if_none_match", if_none_match},
  };
  for (const auto &item : cases) {
    for (const char *path : {"write_errors", "write_errors_missing"}) {
      const auto unsupported = ThrowsMessage<std::exception>(
          AllOf(StartsWith("Unsupported"),
                HasSubstr("with the arguments " + item.first + ".")));
      EXPECT_THAT([&] { op.Write(path, "data", item.second); }, unsupported)
          << item.first << " on " << path;
      EXPECT_THAT([&] { op.GetWriter(path, item.second); }, unsupported)
          << item.first << " on " << path;
    }
  }
  EXPECT_EQ(op.Read("write_errors"), "hello");
  EXPECT_FALSE(op.Exists("write_errors_missing"));

  // A false condition fails the write and leaves the file unchanged. On
  // `memory`, a writer reports it when it closes.
  ASSERT_TRUE(info.write_with_if_not_exists);
  opendal::WriteOptions if_not_exists;
  if_not_exists.if_not_exists = true;
  const auto condition_not_match =
      ThrowsMessage<std::exception>(StartsWith("ConditionNotMatch"));
  EXPECT_THAT([&] { op.Write("write_errors", "data", if_not_exists); },
              condition_not_match);
  auto writer = op.GetWriter("write_errors", if_not_exists);
  writer.Write("data");
  EXPECT_THAT([&] { writer.Close(); }, condition_not_match);
  EXPECT_EQ(op.Read("write_errors"), "hello");
}

TEST(OptionsTest, SuppliedUserMetadataRequiresCapability) {
  using ::testing::AllOf;
  using ::testing::HasSubstr;
  using ::testing::StartsWith;
  using ::testing::ThrowsMessage;

  opendal::Operator dashmap("dashmap");
  ASSERT_FALSE(dashmap.Info().write_with_user_metadata);
  dashmap.Write("file", "existing");

  opendal::WriteOptions options;
  options.user_metadata.emplace();
  EXPECT_THAT([&] { dashmap.Write("file", "new", options); },
              ThrowsMessage<std::exception>(AllOf(
                  StartsWith("Unsupported"),
                  HasSubstr("with the arguments user_metadata"))));
  EXPECT_EQ(dashmap.Read("file"), "existing");
}

TEST(OptionsTest, FilesystemAcceptsBestEffortWriteHeaders) {
  ReaderOptionsTempDir dir;
  opendal::Operator fs("fs", {{"root", dir.path()}});

  opendal::WriteOptions headers;
  headers.cache_control = "max-age=60";
  headers.content_type = "text/plain";
  headers.content_disposition = "inline";
  headers.content_encoding = "identity";
  fs.Write("ignored", "data", headers);
  EXPECT_EQ(fs.Read("ignored"), "data");
  const auto metadata = fs.Stat("ignored");
  EXPECT_TRUE(metadata.IsFile());
  EXPECT_EQ(metadata.ContentLength(), 4);
}

TEST(OptionsTest, WriteOptionsAppendAndConditionOnFs) {
  using ::testing::StartsWith;
  using ::testing::ThrowsMessage;

  ReaderOptionsTempDir dir;
  opendal::Operator op("fs", {{"root", dir.path()}});
  ASSERT_TRUE(op.Info().write_can_append);

  // Appending to a missing file creates it.
  opendal::WriteOptions append;
  append.append = true;
  op.Write("append", "hello", append);
  auto writer = op.GetWriter("append", append);
  writer.Write(" world");
  writer.Close();
  EXPECT_EQ(op.Read("append"), "hello world");

  // Creating a writer does not check the condition; writing or closing it
  // does.
  opendal::WriteOptions if_not_exists;
  if_not_exists.if_not_exists = true;
  auto existing = op.GetWriter("append", if_not_exists);
  EXPECT_THAT(
      [&] {
        existing.Write("data");
        existing.Close();
      },
      ThrowsMessage<std::exception>(StartsWith("ConditionNotMatch")));
  EXPECT_EQ(op.Read("append"), "hello world");
}

#if defined(__GNUC__)
#pragma GCC diagnostic push
#pragma GCC diagnostic error "-Wmissing-field-initializers"
#endif
TEST(OptionsTest, CopyOptionsPositionalInitializerReachesBridge) {
  const opendal::CopyOptions options{
      /*if_not_exists=*/true,
      /*if_match=*/"if_match",
      /*source_version=*/"source_version",
      /*source_content_length_hint=*/1024,
      /*concurrent=*/4,
      /*chunk=*/16,
  };

  const auto ffi = opendal::utils::ToFfiOptions(options);

  EXPECT_TRUE(ffi.if_not_exists);
  EXPECT_TRUE(ffi.if_match.has_value);
  EXPECT_EQ(std::string(ffi.if_match.value), "if_match");
  EXPECT_TRUE(ffi.source_version.has_value);
  EXPECT_EQ(std::string(ffi.source_version.value), "source_version");
  EXPECT_TRUE(ffi.source_content_length_hint.has_value);
  EXPECT_EQ(ffi.source_content_length_hint.value, std::uint64_t{1024});
  EXPECT_EQ(ffi.concurrent, std::size_t{4});
  EXPECT_TRUE(ffi.chunk.has_value);
  EXPECT_EQ(ffi.chunk.value, std::size_t{16});
  EXPECT_FALSE(ffi.replace_metadata);
}

TEST(OptionsTest, CopyOptionsPositionalReplaceMetadataOmitsNewFields) {
  const opendal::CopyOptions options{
      /*if_not_exists=*/false,
      /*if_match=*/{},
      /*source_version=*/{},
      /*source_content_length_hint=*/1024,
      /*concurrent=*/4,
      /*chunk=*/16,
      /*replace_metadata=*/true,
  };

  const auto ffi = opendal::utils::ToFfiOptions(options);
  EXPECT_TRUE(ffi.replace_metadata);
  EXPECT_FALSE(ffi.user_metadata.has_value);
  EXPECT_FALSE(ffi.content_type.has_value);
  EXPECT_FALSE(ffi.content_language.has_value);
  EXPECT_FALSE(ffi.content_disposition.has_value);
  EXPECT_FALSE(ffi.content_encoding.has_value);
  EXPECT_FALSE(ffi.cache_control.has_value);
}
#if defined(__GNUC__)
#pragma GCC diagnostic pop
#endif

TEST(OptionsTest, CopyOptionsPositionalMetadataReachesBridge) {
  const opendal::CopyOptions options{
      /*if_not_exists=*/false,
      /*if_match=*/{},
      /*source_version=*/{},
      /*source_content_length_hint=*/{},
      /*concurrent=*/0,
      /*chunk=*/{},
      /*replace_metadata=*/true,
      /*user_metadata=*/
      std::unordered_map<std::string, std::string>{{"owner", "cpp"}},
      /*content_type=*/"text/plain",
      /*content_language=*/"fr-CA, en",
      /*content_disposition=*/"inline",
      /*content_encoding=*/"identity",
      /*cache_control=*/"max-age=60",
  };

  const auto ffi = opendal::utils::ToFfiOptions(options);
  EXPECT_TRUE(ffi.replace_metadata);
  ASSERT_TRUE(ffi.user_metadata.has_value);
  ASSERT_EQ(ffi.user_metadata.value.size(), std::size_t{1});
  EXPECT_EQ(std::string(ffi.user_metadata.value[0].key), "owner");
  EXPECT_EQ(std::string(ffi.user_metadata.value[0].value), "cpp");
  EXPECT_TRUE(ffi.content_type.has_value);
  EXPECT_EQ(std::string(ffi.content_type.value), "text/plain");
  EXPECT_TRUE(ffi.content_language.has_value);
  EXPECT_EQ(std::string(ffi.content_language.value), "fr-CA, en");
  EXPECT_TRUE(ffi.content_disposition.has_value);
  EXPECT_EQ(std::string(ffi.content_disposition.value), "inline");
  EXPECT_TRUE(ffi.content_encoding.has_value);
  EXPECT_EQ(std::string(ffi.content_encoding.value), "identity");
  EXPECT_TRUE(ffi.cache_control.has_value);
  EXPECT_EQ(std::string(ffi.cache_control.value), "max-age=60");
  EXPECT_FALSE(ffi.if_none_match.has_value);
  EXPECT_FALSE(ffi.if_version_match.has_value);
  EXPECT_FALSE(ffi.if_version_not_match.has_value);
  EXPECT_FALSE(ffi.if_not_changed.has_value);
}

TEST(OptionsTest, CopyConditionsKeepSourceAndDestinationDistinct) {
  opendal::CopyOptions options;
  options.source_version = "source";
  options.if_none_match = "";
  options.if_version_match = "destination-v1";
  options.if_version_not_match = "destination-v2";
  options.if_not_changed.emplace();
  options.if_not_changed->version = "snapshot";
  options.if_not_changed->etag = "W/\"weak\"";

  const auto ffi = opendal::utils::ToFfiOptions(options);
  ASSERT_TRUE(ffi.source_version.has_value);
  EXPECT_EQ(std::string(ffi.source_version.value), "source");
  ASSERT_TRUE(ffi.if_none_match.has_value);
  EXPECT_TRUE(ffi.if_none_match.value.empty());
  ASSERT_TRUE(ffi.if_version_match.has_value);
  EXPECT_EQ(std::string(ffi.if_version_match.value), "destination-v1");
  ASSERT_TRUE(ffi.if_version_not_match.has_value);
  EXPECT_EQ(std::string(ffi.if_version_not_match.value), "destination-v2");
  ASSERT_TRUE(ffi.if_not_changed.has_value);
  ASSERT_TRUE(ffi.if_not_changed.version.has_value);
  EXPECT_EQ(std::string(ffi.if_not_changed.version.value), "snapshot");
  ASSERT_TRUE(ffi.if_not_changed.etag.has_value);
  EXPECT_EQ(std::string(ffi.if_not_changed.etag.value), "W/\"weak\"");
}

TEST(OptionsTest, CopyOptionsStructuredBindingsKeepMemberOrder) {
  opendal::CopyOptions options;
  auto &[if_not_exists, if_match, source_version, source_content_length_hint,
         concurrent, chunk, replace_metadata, user_metadata, content_type,
         content_language, content_disposition, content_encoding, cache_control,
         if_none_match, if_version_match, if_version_not_match,
         if_not_changed] = options;

  static_assert(
      std::is_same_v<
          std::tuple<decltype(if_not_exists), decltype(if_match),
                     decltype(source_version),
                     decltype(source_content_length_hint), decltype(concurrent),
                     decltype(chunk), decltype(replace_metadata),
                     decltype(user_metadata), decltype(content_type),
                     decltype(content_language), decltype(content_disposition),
                     decltype(content_encoding), decltype(cache_control),
                     decltype(if_none_match), decltype(if_version_match),
                     decltype(if_version_not_match), decltype(if_not_changed)>,
          std::tuple<
              bool, OptionalString, OptionalString,
              std::optional<std::uint64_t>, std::size_t,
              std::optional<std::size_t>, bool,
              std::optional<std::unordered_map<std::string, std::string>>,
              OptionalString, OptionalString, OptionalString, OptionalString,
              OptionalString, OptionalString, OptionalString, OptionalString,
              std::optional<opendal::Metadata>>>);

  EXPECT_EQ(&if_not_exists, &options.if_not_exists);
  EXPECT_EQ(&if_match, &options.if_match);
  EXPECT_EQ(&source_version, &options.source_version);
  EXPECT_EQ(&source_content_length_hint, &options.source_content_length_hint);
  EXPECT_EQ(&concurrent, &options.concurrent);
  EXPECT_EQ(&chunk, &options.chunk);
  EXPECT_EQ(&replace_metadata, &options.replace_metadata);
  EXPECT_EQ(&user_metadata, &options.user_metadata);
  EXPECT_EQ(&content_type, &options.content_type);
  EXPECT_EQ(&content_language, &options.content_language);
  EXPECT_EQ(&content_disposition, &options.content_disposition);
  EXPECT_EQ(&content_encoding, &options.content_encoding);
  EXPECT_EQ(&cache_control, &options.cache_control);
  EXPECT_EQ(&if_none_match, &options.if_none_match);
  EXPECT_EQ(&if_version_match, &options.if_version_match);
  EXPECT_EQ(&if_version_not_match, &options.if_version_not_match);
  EXPECT_EQ(&if_not_changed, &options.if_not_changed);
}

TEST(OptionsTest, DefaultCopyOptionsReachBridgeAbsent) {
  const opendal::CopyOptions options;

  const auto ffi = opendal::utils::ToFfiOptions(options);

  EXPECT_FALSE(ffi.if_not_exists);
  EXPECT_FALSE(ffi.if_match.has_value);
  EXPECT_FALSE(ffi.source_version.has_value);
  EXPECT_FALSE(ffi.source_content_length_hint.has_value);
  EXPECT_EQ(ffi.concurrent, std::size_t{0});
  EXPECT_FALSE(ffi.chunk.has_value);
  EXPECT_FALSE(ffi.replace_metadata);
  EXPECT_FALSE(ffi.user_metadata.has_value);
  EXPECT_TRUE(ffi.user_metadata.value.empty());
  EXPECT_FALSE(ffi.content_type.has_value);
  EXPECT_FALSE(ffi.content_language.has_value);
  EXPECT_FALSE(ffi.content_disposition.has_value);
  EXPECT_FALSE(ffi.content_encoding.has_value);
  EXPECT_FALSE(ffi.cache_control.has_value);
  EXPECT_FALSE(ffi.if_none_match.has_value);
  EXPECT_FALSE(ffi.if_version_match.has_value);
  EXPECT_FALSE(ffi.if_version_not_match.has_value);
  EXPECT_FALSE(ffi.if_not_changed.has_value);
}

TEST(OptionsTest, CopyReplaceMetadataRequiresCapability) {
  using ::testing::AllOf;
  using ::testing::HasSubstr;
  using ::testing::StartsWith;
  using ::testing::ThrowsMessage;

  ReaderOptionsTempDir dir;
  opendal::Operator op("fs", {{"root", dir.path()}});
  op.Write("source", "hello");

  opendal::CopyOptions options;
  options.replace_metadata = true;
  EXPECT_THAT(
      [&] { op.Copy("source", "source", options); },
      ThrowsMessage<std::exception>(
          AllOf(StartsWith("Unsupported"), HasSubstr("replace_metadata"))));
  EXPECT_EQ(op.Read("source"), "hello");
}

TEST(OptionsTest, CopyOptionsSucceedOnFs) {
  // `memory` cannot copy, and `fs` copies in one step, so it ignores the
  // execution options.
  ReaderOptionsTempDir dir;
  opendal::Operator op("fs", {{"root", dir.path()}});
  ASSERT_TRUE(op.Info().copy);
  ASSERT_FALSE(op.Info().copy_can_multi);
  op.Write("source", "0123456789");

  opendal::CopyOptions hint;
  hint.source_content_length_hint = 10;
  opendal::CopyOptions chunked;
  chunked.concurrent = 2;
  chunked.chunk = 3;
  opendal::CopyOptions no_chunk;
  no_chunk.concurrent = 2;
  no_chunk.chunk = 0;
  const std::pair<std::string, opendal::CopyOptions> cases[] = {
      {"default", opendal::CopyOptions{}},
      {"hint", hint},
      {"chunked", chunked},
      {"no_chunk", no_chunk},
  };
  for (const auto &item : cases) {
    op.Copy("source", "copy_" + item.first, item.second);
    EXPECT_EQ(op.Read("copy_" + item.first), "0123456789") << item.first;
  }
  EXPECT_EQ(op.Read("source"), "0123456789");
}

TEST(OptionsTest, CopyOptionsErrorsStartWithErrorKind) {
  using ::testing::AllOf;
  using ::testing::HasSubstr;
  using ::testing::StartsWith;
  using ::testing::ThrowsMessage;

  ReaderOptionsTempDir dir;
  opendal::Operator op("fs", {{"root", dir.path()}});
  op.Write("source", "hello");
  op.Write("destination", "world");

  // `fs` supports none of these, so each one fails before the copy reaches
  // storage, even when the source is missing.
  const auto info = op.Info();
  ASSERT_FALSE(info.copy_with_if_not_exists);
  ASSERT_FALSE(info.copy_with_if_match);
  ASSERT_FALSE(info.copy_with_source_version);
  ASSERT_FALSE(info.copy_with_if_none_match);
  ASSERT_FALSE(info.copy_with_if_version_match);
  ASSERT_FALSE(info.copy_with_if_version_not_match);
  opendal::CopyOptions if_not_exists;
  if_not_exists.if_not_exists = true;
  opendal::CopyOptions if_match;
  if_match.if_match = "\"etag\"";
  opendal::CopyOptions source_version;
  source_version.source_version = "version";
  opendal::CopyOptions if_none_match;
  if_none_match.if_none_match = "\"other\"";
  opendal::CopyOptions if_version_match;
  if_version_match.if_version_match = "v1";
  opendal::CopyOptions if_version_not_match;
  if_version_not_match.if_version_not_match = "v2";
  const std::pair<std::string, opendal::CopyOptions> cases[] = {
      {"if_not_exists", if_not_exists},
      {"if_match", if_match},
      {"source_version", source_version},
      {"if_none_match", if_none_match},
      {"if_version_match", if_version_match},
      {"if_version_not_match", if_version_not_match},
  };
  for (const auto &item : cases) {
    for (const char *source : {"source", "missing"}) {
      EXPECT_THAT([&] { op.Copy(source, "destination", item.second); },
                  ThrowsMessage<std::exception>(AllOf(
                      StartsWith("Unsupported"),
                      HasSubstr("with the arguments " + item.first + "."))))
          << item.first << " from " << source;
    }
  }
  EXPECT_EQ(op.Read("destination"), "world");

  opendal::CopyOptions snapshot;
  snapshot.if_not_changed.emplace();
  snapshot.if_not_changed->etag = "W/\"weak\"";
  EXPECT_THAT([&] { op.Copy("source", "destination", snapshot); },
              ThrowsMessage<std::exception>(StartsWith("ConfigInvalid")));
  snapshot.if_not_changed->etag = "\"current\"";
  snapshot.if_match = "\"stale\"";
  EXPECT_THAT([&] { op.Copy("source", "destination", snapshot); },
              ThrowsMessage<std::exception>(StartsWith("ConditionNotMatch")));
  EXPECT_EQ(op.Read("destination"), "world");

  // A missing source fails the copy.
  EXPECT_THAT(
      [&] { op.Copy("missing", "destination", opendal::CopyOptions{}); },
      ThrowsMessage<std::exception>(StartsWith("NotFound")));
  EXPECT_EQ(op.Read("destination"), "world");
}

TEST(OptionsTest, RenameOptionsPositionalInitializerReachesBridge) {
  // Every member in its released order.
  const opendal::RenameOptions options{/*if_not_exists=*/true};

  const auto ffi = opendal::utils::ToFfiOptions(options);

  EXPECT_TRUE(ffi.if_not_exists);
}

TEST(OptionsTest, RenameOptionsStructuredBindingsKeepMemberOrder) {
  opendal::RenameOptions options;
  auto &[if_not_exists] = options;

  static_assert(
      std::is_same_v<std::tuple<decltype(if_not_exists)>, std::tuple<bool>>);

  EXPECT_EQ(&if_not_exists, &options.if_not_exists);
}

TEST(OptionsTest, DefaultRenameOptionsReachBridgeAbsent) {
  const opendal::RenameOptions options;

  const auto ffi = opendal::utils::ToFfiOptions(options);

  EXPECT_FALSE(ffi.if_not_exists);
}

TEST(OptionsTest, RenameOptionsSucceedOnFs) {
  // `memory` cannot rename.
  ReaderOptionsTempDir dir;
  opendal::Operator op("fs", {{"root", dir.path()}});
  ASSERT_TRUE(op.Info().rename);
  op.Write("source", "hello");

  op.Rename("source", "destination", opendal::RenameOptions{});

  EXPECT_EQ(op.Read("destination"), "hello");
  EXPECT_FALSE(op.Exists("source"));
}

TEST(OptionsTest, RenameOptionsIfNotExistsOnFs) {
  using ::testing::AllOf;
  using ::testing::HasSubstr;
  using ::testing::StartsWith;
  using ::testing::ThrowsMessage;

  ReaderOptionsTempDir dir;
  opendal::Operator op("fs", {{"root", dir.path()}});
  op.Write("source", "hello");
  op.Write("destination", "world");
  opendal::RenameOptions if_not_exists;
  if_not_exists.if_not_exists = true;

#if defined(__linux__) && !defined(__ANDROID__)
  // `fs` renames with `RENAME_NOREPLACE` on Linux.
  ASSERT_TRUE(op.Info().rename_with_if_not_exists);
  EXPECT_THAT([&] { op.Rename("source", "destination", if_not_exists); },
              ThrowsMessage<std::exception>(StartsWith("ConditionNotMatch")));
  EXPECT_EQ(op.Read("source"), "hello");
  EXPECT_EQ(op.Read("destination"), "world");

  op.Rename("source", "empty", if_not_exists);
  EXPECT_EQ(op.Read("empty"), "hello");
  EXPECT_FALSE(op.Exists("source"));
#else
  // Elsewhere `fs` does not support `if_not_exists`, so it fails before the
  // rename reaches storage, even when the source is missing.
  ASSERT_FALSE(op.Info().rename_with_if_not_exists);
  for (const char *source : {"source", "missing"}) {
    EXPECT_THAT([&] { op.Rename(source, "empty", if_not_exists); },
                ThrowsMessage<std::exception>(
                    AllOf(StartsWith("Unsupported"),
                          HasSubstr("with the arguments if_not_exists."))))
        << source;
  }
  EXPECT_EQ(op.Read("source"), "hello");
  EXPECT_FALSE(op.Exists("empty"));
#endif
}

TEST(OptionsTest, RenameOptionsMissingSourceFailsWithNotFound) {
  using ::testing::StartsWith;
  using ::testing::ThrowsMessage;

  ReaderOptionsTempDir dir;
  opendal::Operator op("fs", {{"root", dir.path()}});
  op.Write("destination", "world");

  EXPECT_THAT(
      [&] { op.Rename("missing", "destination", opendal::RenameOptions{}); },
      ThrowsMessage<std::exception>(StartsWith("NotFound")));
  EXPECT_EQ(op.Read("destination"), "world");
}

TEST(OptionsTest, DeleterOptionsPositionalInitializerReachesBridge) {
  const opendal::DeleterOptions options{/*concurrent=*/4};

  const auto ffi = opendal::utils::ToFfiOptions(options);

  EXPECT_EQ(ffi.concurrent, std::size_t{4});
}

TEST(OptionsTest, DeleterOptionsStructuredBindingsKeepMemberOrder) {
  opendal::DeleterOptions options;
  auto &[concurrent] = options;

  static_assert(
      std::is_same_v<std::tuple<decltype(concurrent)>, std::tuple<std::size_t>>);

  EXPECT_EQ(&concurrent, &options.concurrent);
}

TEST(OptionsTest, DefaultDeleterOptionsReachBridgeDefault) {
  const opendal::DeleterOptions options;

  const auto ffi = opendal::utils::ToFfiOptions(options);

  EXPECT_EQ(ffi.concurrent, std::size_t{0});
}

TEST(OptionsTest, DeleterOptionsSucceedOnMemory) {
  opendal::Operator op("memory");

  for (const std::size_t concurrent : {std::size_t{0}, std::size_t{1},
                                       std::size_t{4}}) {
    const std::string prefix =
        "deleter_opts_" + std::to_string(concurrent) + "/";
    std::vector<std::string> paths;
    for (int i = 0; i < 6; ++i) {
      auto path = prefix + "file_" + std::to_string(i);
      op.Write(path, "data");
      ASSERT_TRUE(op.Exists(path));
      paths.push_back(std::move(path));
    }

    opendal::DeleterOptions options;
    options.concurrent = concurrent;
    auto deleter = op.GetDeleter(options);
    for (const auto &path : paths) {
      deleter.Remove(path);
    }
    deleter.Close();

    for (const auto &path : paths) {
      EXPECT_FALSE(op.Exists(path)) << path;
    }
  }
}

TEST(OptionsTest, DeleterRemoveOptionsRecursiveAndUnsupportedOnMemory) {
  using ::testing::AllOf;
  using ::testing::HasSubstr;
  using ::testing::StartsWith;
  using ::testing::ThrowsMessage;

  opendal::Operator op("memory");
  op.Write("a/x", "x");
  op.Write("a/sub/y", "y");
  op.Write("ab/z", "z");

  auto deleter = op.GetDeleter();

  opendal::DeleteOptions recursive;
  recursive.recursive = true;
  deleter.Remove("a/", recursive);
  deleter.Close();

  EXPECT_FALSE(op.Exists("a/x"));
  EXPECT_FALSE(op.Exists("a/sub/y"));
  EXPECT_TRUE(op.Exists("ab/z"));

  // `memory` does not advertise versioned deletes; the error leaves both the
  // target object intact and the deleter handle usable for later calls.
  ASSERT_FALSE(op.Info().delete_with_version);
  opendal::DeleteOptions version;
  version.version = "version";
  EXPECT_THAT([&] { deleter.Remove("ab/z", version); },
              ThrowsMessage<std::exception>(
                  AllOf(StartsWith("Unsupported"),
                        HasSubstr("with the arguments version."))));
  EXPECT_TRUE(op.Exists("ab/z"));

  ExpectDeleteConditionErrorsOnMemory(deleter, "ab/z");
  deleter.Close();
  EXPECT_EQ(op.Read("ab/z"), "z");

  deleter.Remove("ab/z");
  deleter.Close();
  EXPECT_FALSE(op.Exists("ab/z"));
}

TEST(OptionsTest, RestoreOptionsPositionalInitializerReachesBridge) {
  const opendal::RestoreOptions options{
      /*version=*/"version",
      /*if_not_exists=*/true,
  };

  const auto ffi = opendal::utils::ToFfiOptions(options);

  EXPECT_TRUE(ffi.version.has_value);
  EXPECT_EQ(std::string(ffi.version.value), "version");
  EXPECT_TRUE(ffi.if_not_exists);
}

TEST(OptionsTest, RestoreOptionsStructuredBindingsKeepMemberOrder) {
  opendal::RestoreOptions options;
  auto &[version, if_not_exists] = options;

  static_assert(
      std::is_same_v<std::tuple<decltype(version), decltype(if_not_exists)>,
                     std::tuple<OptionalString, bool>>);

  EXPECT_EQ(&version, &options.version);
  EXPECT_EQ(&if_not_exists, &options.if_not_exists);
}

TEST(OptionsTest, DefaultRestoreOptionsReachBridgeAbsent) {
  const opendal::RestoreOptions options;
  EXPECT_FALSE(options.version.has_value());
  EXPECT_FALSE(options.if_not_exists);

  const auto ffi = opendal::utils::ToFfiOptions(options);

  EXPECT_FALSE(ffi.version.has_value);
  EXPECT_FALSE(ffi.if_not_exists);
}

TEST(OptionsTest, RestoreOptionsErrorsOnMemory) {
  using ::testing::StartsWith;
  using ::testing::ThrowsMessage;

  opendal::Operator op("memory");
  ASSERT_FALSE(op.Info().restore);

  EXPECT_THAT([&] { op.Restore("file"); },
              ThrowsMessage<std::exception>(StartsWith("Unsupported")));
  EXPECT_THAT([&] { op.Restore("file", opendal::RestoreOptions{}); },
              ThrowsMessage<std::exception>(StartsWith("Unsupported")));

  opendal::RestoreOptions if_not_exists_only;
  if_not_exists_only.if_not_exists = true;
  EXPECT_THAT([&] { op.Restore("file", if_not_exists_only); },
              ThrowsMessage<std::exception>(StartsWith("ConfigInvalid")));

  EXPECT_THAT([&] { op.Restore("dir/"); },
              ThrowsMessage<std::exception>(StartsWith("IsADirectory")));
}

TEST(OptionsTest, ComposeSourceOptionsPositionalInitializerReachesBridge) {
  opendal::Metadata snapshot;
  snapshot.type = opendal::EntryMode::FILE;
  snapshot.content_length = 123;
  snapshot.content_type = "text/plain";
  snapshot.version = "snap-v1";
  snapshot.etag = "W/\"weak-etag\"";

  const opendal::ComposeSourceOptions options{
      /*version=*/"src-v1",
      /*if_match=*/"\"src-etag\"",
      /*if_not_changed=*/snapshot,
  };

  const auto ffi = opendal::utils::ToFfiOptions(options);

  EXPECT_TRUE(ffi.version.has_value);
  EXPECT_EQ(std::string(ffi.version.value), "src-v1");
  EXPECT_TRUE(ffi.if_match.has_value);
  EXPECT_EQ(std::string(ffi.if_match.value), "\"src-etag\"");
  EXPECT_TRUE(ffi.if_not_changed.has_value);
  EXPECT_TRUE(ffi.if_not_changed.version.has_value);
  EXPECT_EQ(std::string(ffi.if_not_changed.version.value), "snap-v1");
  EXPECT_TRUE(ffi.if_not_changed.etag.has_value);
  EXPECT_EQ(std::string(ffi.if_not_changed.etag.value), "W/\"weak-etag\"");
}

TEST(OptionsTest, ComposeSourceOptionsStructuredBindingsKeepMemberOrder) {
  opendal::ComposeSourceOptions options;
  auto &[version, if_match, if_not_changed] = options;

  static_assert(
      std::is_same_v<std::tuple<decltype(version), decltype(if_match),
                                decltype(if_not_changed)>,
                     std::tuple<OptionalString, OptionalString,
                                std::optional<opendal::Metadata>>>);

  EXPECT_EQ(&version, &options.version);
  EXPECT_EQ(&if_match, &options.if_match);
  EXPECT_EQ(&if_not_changed, &options.if_not_changed);
}

TEST(OptionsTest, DefaultComposeSourceOptionsReachBridgeAbsent) {
  const opendal::ComposeSourceOptions options;

  const auto ffi = opendal::utils::ToFfiOptions(options);

  EXPECT_FALSE(ffi.version.has_value);
  EXPECT_FALSE(ffi.if_match.has_value);
  EXPECT_FALSE(ffi.if_not_changed.has_value);
  EXPECT_FALSE(ffi.if_not_changed.version.has_value);
  EXPECT_FALSE(ffi.if_not_changed.etag.has_value);
}

TEST(OptionsTest, ComposeSourceAggregateLayout) {
  const opendal::ComposeSource default_source;
  EXPECT_TRUE(default_source.path.empty());
  EXPECT_FALSE(default_source.options.version.has_value());

  opendal::ComposeSourceOptions opts;
  opts.version = "v1";
  opendal::ComposeSource source{"part-0", opts};
  auto &[path, options] = source;

  static_assert(
      std::is_same_v<std::tuple<decltype(path), decltype(options)>,
                     std::tuple<std::string, opendal::ComposeSourceOptions>>);
  EXPECT_EQ(&path, &source.path);
  EXPECT_EQ(&options, &source.options);
  EXPECT_EQ(source.path, "part-0");
  ASSERT_TRUE(source.options.version.has_value());
  EXPECT_EQ(*source.options.version, "v1");

  const opendal::ComposeSource path_only{"part-1"};
  EXPECT_EQ(path_only.path, "part-1");
  EXPECT_FALSE(path_only.options.version.has_value());
}

TEST(OptionsTest, ComposeOptionsPositionalInitializerReachesBridge) {
  opendal::Metadata snapshot;
  snapshot.type = opendal::EntryMode::FILE;
  snapshot.content_length = 456;
  snapshot.version = "dst-v1";
  snapshot.etag = "\"dst-etag\"";

  const opendal::ComposeOptions options{
      /*cache_control=*/"no-cache",
      /*content_type=*/"application/octet-stream",
      /*content_disposition=*/"attachment",
      /*content_encoding=*/"gzip",
      /*user_metadata=*/
      std::unordered_map<std::string, std::string>{{"owner", "cpp"}},
      /*if_match=*/"\"match-etag\"",
      /*if_none_match=*/"\"none-etag\"",
      /*if_version_match=*/"v-match",
      /*if_version_not_match=*/"v-none",
      /*if_not_exists=*/true,
      /*if_not_changed=*/snapshot,
      /*concurrent=*/4,
  };

  const auto ffi = opendal::utils::ToFfiOptions(options);

  EXPECT_TRUE(ffi.cache_control.has_value);
  EXPECT_EQ(std::string(ffi.cache_control.value), "no-cache");
  EXPECT_TRUE(ffi.content_type.has_value);
  EXPECT_EQ(std::string(ffi.content_type.value), "application/octet-stream");
  EXPECT_TRUE(ffi.content_disposition.has_value);
  EXPECT_EQ(std::string(ffi.content_disposition.value), "attachment");
  EXPECT_TRUE(ffi.content_encoding.has_value);
  EXPECT_EQ(std::string(ffi.content_encoding.value), "gzip");
  EXPECT_TRUE(ffi.user_metadata.has_value);
  ASSERT_EQ(ffi.user_metadata.value.size(), std::size_t{1});
  EXPECT_EQ(std::string(ffi.user_metadata.value[0].key), "owner");
  EXPECT_EQ(std::string(ffi.user_metadata.value[0].value), "cpp");
  EXPECT_TRUE(ffi.if_match.has_value);
  EXPECT_EQ(std::string(ffi.if_match.value), "\"match-etag\"");
  EXPECT_TRUE(ffi.if_none_match.has_value);
  EXPECT_EQ(std::string(ffi.if_none_match.value), "\"none-etag\"");
  EXPECT_TRUE(ffi.if_version_match.has_value);
  EXPECT_EQ(std::string(ffi.if_version_match.value), "v-match");
  EXPECT_TRUE(ffi.if_version_not_match.has_value);
  EXPECT_EQ(std::string(ffi.if_version_not_match.value), "v-none");
  EXPECT_TRUE(ffi.if_not_exists);
  EXPECT_TRUE(ffi.if_not_changed.has_value);
  EXPECT_TRUE(ffi.if_not_changed.version.has_value);
  EXPECT_EQ(std::string(ffi.if_not_changed.version.value), "dst-v1");
  EXPECT_TRUE(ffi.if_not_changed.etag.has_value);
  EXPECT_EQ(std::string(ffi.if_not_changed.etag.value), "\"dst-etag\"");
  EXPECT_EQ(ffi.concurrent, std::size_t{4});
}

TEST(OptionsTest, ComposeOptionsStructuredBindingsKeepMemberOrder) {
  opendal::ComposeOptions options;
  auto &[cache_control, content_type, content_disposition, content_encoding,
         user_metadata, if_match, if_none_match, if_version_match,
         if_version_not_match, if_not_exists, if_not_changed, concurrent] =
      options;

  static_assert(
      std::is_same_v<
          std::tuple<decltype(cache_control), decltype(content_type),
                     decltype(content_disposition), decltype(content_encoding),
                     decltype(user_metadata), decltype(if_match),
                     decltype(if_none_match), decltype(if_version_match),
                     decltype(if_version_not_match), decltype(if_not_exists),
                     decltype(if_not_changed), decltype(concurrent)>,
          std::tuple<
              OptionalString, OptionalString, OptionalString, OptionalString,
              std::optional<std::unordered_map<std::string, std::string>>,
              OptionalString, OptionalString, OptionalString, OptionalString,
              bool, std::optional<opendal::Metadata>, std::size_t>>);

  EXPECT_EQ(&cache_control, &options.cache_control);
  EXPECT_EQ(&content_type, &options.content_type);
  EXPECT_EQ(&content_disposition, &options.content_disposition);
  EXPECT_EQ(&content_encoding, &options.content_encoding);
  EXPECT_EQ(&user_metadata, &options.user_metadata);
  EXPECT_EQ(&if_match, &options.if_match);
  EXPECT_EQ(&if_none_match, &options.if_none_match);
  EXPECT_EQ(&if_version_match, &options.if_version_match);
  EXPECT_EQ(&if_version_not_match, &options.if_version_not_match);
  EXPECT_EQ(&if_not_exists, &options.if_not_exists);
  EXPECT_EQ(&if_not_changed, &options.if_not_changed);
  EXPECT_EQ(&concurrent, &options.concurrent);
}

TEST(OptionsTest, DefaultComposeOptionsReachBridgeAbsent) {
  const opendal::ComposeOptions options;

  const auto ffi = opendal::utils::ToFfiOptions(options);

  EXPECT_FALSE(ffi.cache_control.has_value);
  EXPECT_FALSE(ffi.content_type.has_value);
  EXPECT_FALSE(ffi.content_disposition.has_value);
  EXPECT_FALSE(ffi.content_encoding.has_value);
  EXPECT_FALSE(ffi.user_metadata.has_value);
  EXPECT_FALSE(ffi.if_match.has_value);
  EXPECT_FALSE(ffi.if_none_match.has_value);
  EXPECT_FALSE(ffi.if_version_match.has_value);
  EXPECT_FALSE(ffi.if_version_not_match.has_value);
  EXPECT_FALSE(ffi.if_not_exists);
  EXPECT_FALSE(ffi.if_not_changed.has_value);
  EXPECT_FALSE(ffi.if_not_changed.version.has_value);
  EXPECT_FALSE(ffi.if_not_changed.etag.has_value);
  EXPECT_EQ(ffi.concurrent, std::size_t{0});
}

TEST(OptionsTest, ComposeOptionsErrorsOnMemory) {
  using ::testing::StartsWith;
  using ::testing::ThrowsMessage;

  opendal::Operator op("memory");
  ASSERT_FALSE(op.Info().compose);

  EXPECT_THAT([&] { op.Compose({"a", "b"}, "out"); },
              ThrowsMessage<std::exception>(StartsWith("Unsupported")));
  EXPECT_THAT([&] { op.Compose({"a", "b"}, "out", opendal::ComposeOptions{}); },
              ThrowsMessage<std::exception>(StartsWith("Unsupported")));
  EXPECT_THAT([&] { op.ComposeSources({{"a"}, {"b"}}, "out"); },
              ThrowsMessage<std::exception>(StartsWith("Unsupported")));
  EXPECT_THAT(
      [&] {
        op.ComposeSources({{"a"}, {"b"}}, "out", opendal::ComposeOptions{});
      },
      ThrowsMessage<std::exception>(StartsWith("Unsupported")));

  EXPECT_THAT([&] { op.Compose({"a"}, "dir/"); },
              ThrowsMessage<std::exception>(StartsWith("IsADirectory")));

  opendal::ComposeOptions invalid_snapshot;
  invalid_snapshot.if_not_changed = opendal::Metadata{};
  EXPECT_THAT([&] { op.Compose({"a"}, "out", invalid_snapshot); },
              ThrowsMessage<std::exception>(StartsWith("ConfigInvalid")));
}
