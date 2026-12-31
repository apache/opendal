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
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <vector>

#include "gtest/gtest.h"
#include "lib.rs.h"
#include "opendal.hpp"
#include "utils/metadata_converter.hpp"

class MetadataTest : public ::testing::Test {
 protected:
  opendal::Operator op;
  std::string scheme = "memory";
  std::unordered_map<std::string, std::string> config;

  void SetUp() override {
    op = opendal::Operator(scheme, config);
    EXPECT_TRUE(op.Available());
  }

  // Helper methods for BDD-style testing
  void given_a_file_exists_with_content(const std::string& path,
                                        const std::string& content) {
    op.Write(path, content);
    EXPECT_TRUE(op.Exists(path));
  }

  void given_a_directory_exists(const std::string& path) {
    op.CreateDir(path);
    EXPECT_TRUE(op.Exists(path));
  }

  opendal::Metadata when_i_get_metadata_for(const std::string& path) {
    return op.Stat(path);
  }

  void then_metadata_should_indicate_file_type(
      const opendal::Metadata& metadata) {
    EXPECT_TRUE(metadata.IsFile());
    EXPECT_FALSE(metadata.IsDir());
    EXPECT_EQ(metadata.Mode(), opendal::EntryMode::FILE);
    EXPECT_EQ(metadata.type, opendal::EntryMode::FILE);
  }

  void then_metadata_should_indicate_directory_type(
      const opendal::Metadata& metadata) {
    EXPECT_FALSE(metadata.IsFile());
    EXPECT_TRUE(metadata.IsDir());
    EXPECT_EQ(metadata.Mode(), opendal::EntryMode::DIR);
    EXPECT_EQ(metadata.type, opendal::EntryMode::DIR);
  }

  void then_content_length_should_be(const opendal::Metadata& metadata,
                                     std::uint64_t expected_length) {
    EXPECT_EQ(metadata.content_length, expected_length);
    EXPECT_EQ(metadata.ContentLength(), expected_length);
  }

  void then_metadata_should_not_be_deleted(const opendal::Metadata& metadata) {
    EXPECT_FALSE(metadata.is_deleted);
    EXPECT_FALSE(metadata.IsDeleted());
  }
};

TEST_F(MetadataTest, FileProperties) {
  const std::pair<std::string, std::size_t> files[] = {
      {"empty_file.txt", 0},
      {"small.txt", 5},
      {"large.txt", 1000},
      {"large_file.bin", 1024 * 1024},
      {std::string(200, 'a') + ".txt", 200},
      {"file-with-dashes.txt", 10},
      {"file_with_underscores.txt", 20},
      {"file.with.dots.txt", 30},
  };
  for (const auto& [path, size] : files) {
    given_a_file_exists_with_content(path, std::string(size, 'X'));
  }
  for (const auto& [path, size] : files) {
    SCOPED_TRACE(path);
    const auto metadata = op.Stat(path);
    then_metadata_should_indicate_file_type(metadata);
    then_content_length_should_be(metadata, size);
    then_metadata_should_not_be_deleted(metadata);
  }
}

// Feature: Directory Metadata Behavior
// As a developer using OpenDAL C++ bindings
// I want to retrieve accurate metadata for directories
// So that I can distinguish between files and directories

TEST_F(MetadataTest, BasicDirectoryProperties) {
  // Scenario: Getting metadata for a directory

  // Given a directory exists
  const std::string dir_path = "test_directory/";
  given_a_directory_exists(dir_path);

  // When I get metadata for the directory
  auto metadata = when_i_get_metadata_for(dir_path);

  // Then the metadata should indicate it's a directory
  then_metadata_should_indicate_directory_type(metadata);

  // And the directory should not be marked as deleted
  then_metadata_should_not_be_deleted(metadata);
}

TEST_F(MetadataTest, NestedDirectories) {
  // Scenario: Getting metadata for nested directories

  // Given nested directories exist
  const std::string parent_dir = "parent/";
  const std::string nested_dir = "parent/child/";
  given_a_directory_exists(parent_dir);
  given_a_directory_exists(nested_dir);

  // When I get metadata for the parent directory
  auto parent_metadata = when_i_get_metadata_for(parent_dir);

  // And I get metadata for the nested directory
  auto nested_metadata = when_i_get_metadata_for(nested_dir);

  // Then both should indicate they are directories
  then_metadata_should_indicate_directory_type(parent_metadata);
  then_metadata_should_indicate_directory_type(nested_metadata);

  // And neither should be marked as deleted
  then_metadata_should_not_be_deleted(parent_metadata);
  then_metadata_should_not_be_deleted(nested_metadata);
}

// Feature: Metadata Object Lifecycle
// As a developer using OpenDAL C++ bindings
// I want metadata objects to behave correctly throughout their lifecycle
// So that I can use them safely in my applications

TEST_F(MetadataTest, CopyAndMove) {
  // Scenario: Copying and moving metadata objects

  // Given a file exists
  const std::string file_path = "lifecycle_test.txt";
  const std::string content = "lifecycle test content";
  given_a_file_exists_with_content(file_path, content);

  // When I get metadata for the file
  auto original_metadata = when_i_get_metadata_for(file_path);

  // And I copy the metadata
  auto copied_metadata = original_metadata;

  // And I move the metadata
  auto moved_metadata = std::move(original_metadata);

  // Then the copied metadata should be identical to the moved one
  EXPECT_EQ(copied_metadata.type, moved_metadata.type);
  EXPECT_EQ(copied_metadata.content_length, moved_metadata.content_length);
  EXPECT_EQ(copied_metadata.is_deleted, moved_metadata.is_deleted);

  // And both should function correctly
  EXPECT_EQ(copied_metadata.IsFile(), moved_metadata.IsFile());
  EXPECT_EQ(copied_metadata.ContentLength(),
            moved_metadata.ContentLength());
}

TEST_F(MetadataTest, DefaultConstruction) {
  // Scenario: Default construction of metadata objects

  // When I create a default metadata object
  opendal::Metadata default_metadata;

  // Then it should have sensible defaults
  EXPECT_EQ(default_metadata.content_length, 0);
  EXPECT_FALSE(default_metadata.is_deleted);
  EXPECT_EQ(default_metadata.ContentLength(), 0);
  EXPECT_FALSE(default_metadata.IsDeleted());

  EXPECT_EQ(default_metadata.Mode(), opendal::EntryMode::UNKNOWN);
  EXPECT_FALSE(default_metadata.IsFile());
  EXPECT_FALSE(default_metadata.IsDir());
}

TEST_F(MetadataTest, EmptyOptionalFields) {
  // Scenario: Accessing optional fields when they're empty

  // Given a default metadata object (which should have empty optional fields)
  opendal::Metadata empty_metadata;

  EXPECT_FALSE(empty_metadata.CacheControl().has_value());
  EXPECT_FALSE(empty_metadata.ContentDisposition().has_value());
  EXPECT_FALSE(empty_metadata.ContentMd5().has_value());
  EXPECT_FALSE(empty_metadata.ContentType().has_value());
  EXPECT_FALSE(empty_metadata.ContentEncoding().has_value());
  EXPECT_FALSE(empty_metadata.Etag().has_value());
  EXPECT_FALSE(empty_metadata.Version().has_value());
  EXPECT_FALSE(empty_metadata.IsCurrent().has_value());
  EXPECT_FALSE(empty_metadata.LastModified().has_value());
}

// Feature: Metadata API Robustness
// As a developer using OpenDAL C++ bindings
// I want the metadata API to be robust and predictable
// So that I can build reliable applications

TEST_F(MetadataTest, RepeatedAccess) {
  // Scenario: Retrieving metadata multiple times for the same file

  // Given a file exists
  const std::string file_path = "repeated_access.txt";
  const std::string content = "repeated access content";
  given_a_file_exists_with_content(file_path, content);

  // When I get metadata multiple times
  auto metadata1 = when_i_get_metadata_for(file_path);
  auto metadata2 = when_i_get_metadata_for(file_path);
  auto metadata3 = when_i_get_metadata_for(file_path);

  // Then all metadata objects should be consistent
  EXPECT_EQ(metadata1.type, metadata2.type);
  EXPECT_EQ(metadata2.type, metadata3.type);
  EXPECT_EQ(metadata1.content_length, metadata2.content_length);
  EXPECT_EQ(metadata2.content_length, metadata3.content_length);
  EXPECT_EQ(metadata1.is_deleted, metadata2.is_deleted);
  EXPECT_EQ(metadata2.is_deleted, metadata3.is_deleted);

  // And all should behave identically
  EXPECT_EQ(metadata1.IsFile(), metadata2.IsFile());
  EXPECT_EQ(metadata2.IsFile(), metadata3.IsFile());
  EXPECT_EQ(metadata1.ContentLength(), metadata2.ContentLength());
  EXPECT_EQ(metadata2.ContentLength(), metadata3.ContentLength());
}

TEST_F(MetadataTest, AfterFileModification) {
  // Scenario: Getting metadata after modifying a file

  // Given a file exists with initial content
  const std::string file_path = "modifiable_file.txt";
  const std::string initial_content = "initial content";
  const std::string modified_content = "modified content with more text";
  given_a_file_exists_with_content(file_path, initial_content);

  // When I get initial metadata
  auto initial_metadata = when_i_get_metadata_for(file_path);

  // And I modify the file content
  op.Write(file_path, modified_content);

  // And I get metadata again
  auto modified_metadata = when_i_get_metadata_for(file_path);

  // Then both should indicate file type
  then_metadata_should_indicate_file_type(initial_metadata);
  then_metadata_should_indicate_file_type(modified_metadata);

  // And the content length should reflect the change
  then_content_length_should_be(initial_metadata, initial_content.length());
  then_content_length_should_be(modified_metadata, modified_content.length());
}

TEST_F(MetadataTest, WrittenFieldsRoundTrip) {
  opendal::WriteOptions options;
  options.cache_control = "no-cache";
  options.content_type = "text/plain";
  options.content_disposition = "inline";
  options.content_encoding = "identity";
  options.user_metadata =
      std::unordered_map<std::string, std::string>{{"owner", "opendal"}};
  op.Write("written_fields.txt", "content", options);

  auto metadata = when_i_get_metadata_for("written_fields.txt");

  EXPECT_EQ(metadata.CacheControl(), "no-cache");
  EXPECT_EQ(metadata.ContentType(), "text/plain");
  EXPECT_EQ(metadata.ContentDisposition(), "inline");
  EXPECT_EQ(metadata.ContentEncoding(), "identity");
  const std::unordered_map<std::string, std::string> expected{
      {"owner", "opendal"}};
  EXPECT_EQ(metadata.UserMetadata(), expected);
  EXPECT_EQ(metadata.user_metadata, expected);
  EXPECT_EQ(metadata.ContentLanguage(), std::nullopt);
  EXPECT_EQ(metadata.Checksum(), std::nullopt);
}

TEST(MetadataConversionTest, OwnsChecksumAlgorithmAndRawDigest) {
  const auto metadata = [] {
    opendal::ffi::metadata::Metadata raw{};
    raw.checksum.has_value = true;
    raw.checksum.algorithm = "crc32c";
    raw.checksum.digest = {0x00, 0xff, 0x80, 0x42};
    return opendal::utils::parse_metadata(raw);
  }();

  ASSERT_TRUE(metadata.Checksum().has_value());
  EXPECT_EQ(metadata.Checksum()->algorithm, "crc32c");
  const std::vector<std::uint8_t> expected{0x00, 0xff, 0x80, 0x42};
  EXPECT_EQ(metadata.Checksum()->digest, expected);
  EXPECT_EQ(&metadata.Checksum(), &metadata.checksum);
}

TEST_F(MetadataTest, ContentLanguageCrossesBridge) {
  // C++ WriteOptions cannot set Content-Language, so a testing hook writes it
  // from Rust. Operator::Stat converts its result with utils::parse_metadata.
  const std::unique_ptr<opendal::ffi::Operator,
                        decltype(&opendal::ffi::delete_operator)>
      language_op(opendal::ffi::new_test_content_language_operator(
                      "language.txt", "en-US"),
                  &opendal::ffi::delete_operator);

  const auto metadata =
      opendal::utils::parse_metadata(language_op->stat("language.txt"));

  EXPECT_EQ(metadata.ContentLanguage(), "en-US");
  EXPECT_EQ(metadata.content_language, "en-US");
}

namespace {

// The `opendal::Metadata` API as declared in `data_structure.hpp` before the
// class was generated. Existing callers rely on these exact types.
using opendal::EntryMode;
using opendal::Metadata;
using OptionalString = std::optional<std::string>;
using OptionalTime = std::optional<std::chrono::system_clock::time_point>;

static_assert(std::is_same_v<std::underlying_type_t<EntryMode>, int>);
static_assert(static_cast<int>(EntryMode::FILE) == 1);
static_assert(static_cast<int>(EntryMode::DIR) == 2);
static_assert(static_cast<int>(EntryMode::UNKNOWN) == 0);

static_assert(std::is_same_v<decltype(Metadata::type), EntryMode>);
static_assert(
    std::is_same_v<decltype(Metadata::content_length), std::uint64_t>);
static_assert(
    std::is_same_v<decltype(Metadata::cache_control), OptionalString>);
static_assert(
    std::is_same_v<decltype(Metadata::content_disposition), OptionalString>);
static_assert(std::is_same_v<decltype(Metadata::content_md5), OptionalString>);
static_assert(std::is_same_v<decltype(Metadata::content_type), OptionalString>);
static_assert(
    std::is_same_v<decltype(Metadata::content_encoding), OptionalString>);
static_assert(std::is_same_v<decltype(Metadata::etag), OptionalString>);
static_assert(std::is_same_v<decltype(Metadata::last_modified), OptionalTime>);
static_assert(std::is_same_v<decltype(Metadata::version), OptionalString>);
static_assert(
    std::is_same_v<decltype(Metadata::is_current), std::optional<bool>>);
static_assert(std::is_same_v<decltype(Metadata::is_deleted), bool>);

static_assert(
    std::is_same_v<decltype(&Metadata::Mode), EntryMode (Metadata::*)() const>);
static_assert(
    std::is_same_v<decltype(&Metadata::IsFile), bool (Metadata::*)() const>);
static_assert(
    std::is_same_v<decltype(&Metadata::IsDir), bool (Metadata::*)() const>);
static_assert(std::is_same_v<decltype(&Metadata::ContentLength),
                             std::uint64_t (Metadata::*)() const>);
static_assert(std::is_same_v<decltype(&Metadata::CacheControl),
                             const OptionalString& (Metadata::*)() const>);
static_assert(std::is_same_v<decltype(&Metadata::ContentDisposition),
                             const OptionalString& (Metadata::*)() const>);
static_assert(std::is_same_v<decltype(&Metadata::ContentMd5),
                             const OptionalString& (Metadata::*)() const>);
static_assert(std::is_same_v<decltype(&Metadata::ContentType),
                             const OptionalString& (Metadata::*)() const>);
static_assert(std::is_same_v<decltype(&Metadata::ContentEncoding),
                             const OptionalString& (Metadata::*)() const>);
static_assert(std::is_same_v<decltype(&Metadata::Etag),
                             const OptionalString& (Metadata::*)() const>);
static_assert(std::is_same_v<decltype(&Metadata::LastModified),
                             const OptionalTime& (Metadata::*)() const>);
static_assert(std::is_same_v<decltype(&Metadata::Version),
                             const OptionalString& (Metadata::*)() const>);
static_assert(std::is_same_v<decltype(&Metadata::IsCurrent),
                             const std::optional<bool>& (Metadata::*)() const>);
static_assert(
    std::is_same_v<decltype(&Metadata::IsDeleted), bool (Metadata::*)() const>);

// `Metadata() = default;` keeps the class an aggregate only before C++20, so
// C++17 callers may brace-initialize it by position.
#if __cplusplus < 202002L
TEST(MetadataCompatibilityTest, PositionalInitializerKeepsFrozenOrder) {
  const auto modified =
      std::chrono::system_clock::time_point(std::chrono::seconds(7));
  // `type` through `is_deleted` in their order before the class was
  // generated, then the members appended since.
  const Metadata metadata{
      EntryMode::DIR,
      42,
      "cache_control",
      "content_disposition",
      "content_md5",
      "content_type",
      "content_encoding",
      "etag",
      modified,
      "version",
      false,
      true,
      "content_language",
      std::unordered_map<std::string, std::string>{{"owner", "opendal"}},
  };

  EXPECT_EQ(metadata.type, EntryMode::DIR);
  EXPECT_EQ(metadata.content_length, 42u);
  EXPECT_EQ(metadata.cache_control, "cache_control");
  EXPECT_EQ(metadata.content_disposition, "content_disposition");
  EXPECT_EQ(metadata.content_md5, "content_md5");
  EXPECT_EQ(metadata.content_type, "content_type");
  EXPECT_EQ(metadata.content_encoding, "content_encoding");
  EXPECT_EQ(metadata.etag, "etag");
  EXPECT_EQ(metadata.last_modified, modified);
  EXPECT_EQ(metadata.version, "version");
  EXPECT_EQ(metadata.is_current, false);
  EXPECT_TRUE(metadata.is_deleted);
  EXPECT_EQ(metadata.content_language, "content_language");
  const std::unordered_map<std::string, std::string> expected{
      {"owner", "opendal"}};
  EXPECT_EQ(metadata.user_metadata, expected);
  EXPECT_EQ(metadata.checksum, std::nullopt);
}

// The members appended since have default member initializers, so existing
// initializers of `type` through `is_deleted` stay complete for callers that
// build with `-Werror=missing-field-initializers`.
#if defined(__GNUC__)
#pragma GCC diagnostic push
#pragma GCC diagnostic error "-Wmissing-field-initializers"
#endif
TEST(MetadataCompatibilityTest, HandWrittenPositionalInitializerIsComplete) {
  const Metadata metadata{
      EntryMode::FILE,
      1,
      "cache_control",
      "content_disposition",
      "content_md5",
      "content_type",
      "content_encoding",
      "etag",
      std::chrono::system_clock::time_point(std::chrono::seconds(1)),
      "version",
      true,
      false,
  };

  EXPECT_EQ(metadata.content_language, std::nullopt);
  EXPECT_EQ(metadata.user_metadata, std::nullopt);
}
#if defined(__GNUC__)
#pragma GCC diagnostic pop
#endif
#endif

}  // namespace
