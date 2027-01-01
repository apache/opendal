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

#include <iterator>
#include <limits>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include <gmock/gmock.h>

#include "framework/test_framework.hpp"
#include "helpers/mock_operator.hpp"

namespace opendal::test {

TEST(OpenDALOperatorTest, FromUriOverridesMatchingQueryKeys) {
  auto op = Operator::FromUri(
      "memory:///?layers=capability_override"
      "&layer.capability_override.overrides=invalid",
      {{"layer.capability_override.overrides",
        "write_with_if_not_exists=false"}});
  EXPECT_FALSE(op.Info().write_with_if_not_exists);
}

TEST(OpenDALOperatorTest, FromUriRejectsMalformedUri) {
  EXPECT_THAT([] { Operator::FromUri("memory://["); },
              ::testing::ThrowsMessage<std::exception>(
                  ::testing::StartsWith("ConfigInvalid")));
}

// Scenario: OpenDAL Blocking Operations
OPENDAL_TEST_F(OpenDALTest, BasicTest) {
  std::string file_path = "test";
  std::string dir_path = "test_dir/";
  std::string_view data = "abc";

  // write
  op_.Write(file_path, data);

  // read
  auto res = op_.Read(file_path);
  EXPECT_EQ(res, data);

  // check existence
  EXPECT_TRUE(op_.Exists(file_path));

  // create directory
  op_.CreateDir(dir_path);
  EXPECT_TRUE(op_.Exists(dir_path));

  // get metadata
  auto metadata = op_.Stat(file_path);
  EXPECT_EQ(metadata.type, opendal::EntryMode::FILE);
  EXPECT_EQ(metadata.content_length, data.size());

  // list entries
  auto list_file_path = dir_path + file_path;
  op_.Write(list_file_path, data);
  auto entries = op_.List(dir_path);
  EXPECT_EQ(entries.size(), 2);
  std::unordered_set<std::string> paths;
  for (const auto &entry : entries) {
    paths.insert(entry.path);
  }
  EXPECT_TRUE(paths.find(dir_path) != paths.end());
  EXPECT_TRUE(paths.find(list_file_path) != paths.end());

  // remove files and the empty directory
  op_.Remove(file_path);
  op_.Remove(list_file_path);
  op_.Remove(dir_path);
  EXPECT_FALSE(op_.Exists(file_path));
  EXPECT_FALSE(op_.Exists(list_file_path));
  EXPECT_FALSE(op_.Exists(dir_path));
}

OPENDAL_TEST_F(OpenDALTest, ReaderTest) {
  std::string file_path = "test";
  constexpr int size = 2000;
  std::string data(size, 0);

  for (auto &d : data) {
    d = rng_() % 256;
  }

  // write
  op_.Write(file_path, data);

  // get reader
  auto reader = op_.GetReader(file_path);
  // uint8_t part_data[100];
  std::string part_data(100, 0);
  reader.Seek(200, std::ios::cur);
  reader.Read(part_data.data(), 100);
  EXPECT_EQ(reader.Seek(0, std::ios::cur), 300);
  for (int i = 0; i < 100; ++i) {
    EXPECT_EQ(part_data[i], data[200 + i]);
  }

  std::string positional_data(100, 0);
  auto positional_read_size = reader.ReadAt(positional_data.data(), /*size=*/ 100, /*offset=*/500);
  EXPECT_EQ(positional_read_size, 100);
  EXPECT_EQ(reader.Seek(0, std::ios::cur), 300);
  for (int i = 0; i < 100; ++i) {
    EXPECT_EQ(positional_data[i], data[500 + i]);
  }
  reader.Seek(0, std::ios::beg);

  // reader stream
  opendal::ReaderStream stream(op_.GetReader(file_path));

  auto read_fn = [&](std::size_t to_read, std::streampos expected_tellg) {
    std::vector<char> v(to_read);
    stream.read(v.data(), v.size());
    EXPECT_TRUE(!!stream);
    EXPECT_EQ(stream.tellg(), expected_tellg);
  };

  EXPECT_EQ(stream.tellg(), 0);
  read_fn(10, 10);
  read_fn(15, 25);
  read_fn(15, 40);
  stream.get();
  EXPECT_EQ(stream.tellg(), 41);
  read_fn(1000, 1041);

  stream.seekg(0, std::ios::beg);
  std::string reader_data(std::istreambuf_iterator<char>{stream}, {});
  EXPECT_EQ(reader_data, data);
}

OPENDAL_TEST_F(OpenDALTest, WriterTest) {
  auto writer = op_.GetWriter("writer_test");
  writer.Write("hello ");
  writer.Write("world");
  writer.Flush();
  writer.Close();

  EXPECT_EQ(op_.Read("writer_test"), "hello world");
}

OPENDAL_TEST_F(OpenDALTest, DeleterTest) {
  OPENDAL_SKIP_IF_UNSUPPORTED_WRITE();
  OPENDAL_SKIP_IF_UNSUPPORTED_DELETE();
  if (!capability_.stat) {
    GTEST_SKIP() << "Stat operations not supported by service: "
                 << TestConfig::instance().service_name();
  }

  op_.Write("deleter_a", "a");
  op_.Write("deleter_b", "b");

  auto deleter = op_.GetDeleter();
  deleter.Remove("deleter_a");
  deleter.Remove("deleter_b");
  deleter.Close();

  EXPECT_FALSE(op_.Exists("deleter_a"));
  EXPECT_FALSE(op_.Exists("deleter_b"));

  // Repeated close on an already flushed deleter succeeds.
  EXPECT_NO_THROW(deleter.Close());

  // Closing a fresh deleter with no queued removals succeeds.
  auto empty_deleter = op_.GetDeleter();
  EXPECT_NO_THROW(empty_deleter.Close());
}

OPENDAL_TEST_F(OpenDALTest, ListerTest) {
  std::string dir_path = "test_dir/";
  op_.CreateDir(dir_path);
  auto test1_path = dir_path + "test1";
  op_.Write(test1_path, "123");
  auto test2_path = dir_path + "test2";
  op_.Write(test2_path, "456");

  auto lister = op_.GetLister("test_dir/");

  std::unordered_set<std::string> paths;
  for (const auto &entry : lister) {
    paths.insert(entry.path);
  }
  EXPECT_EQ(paths.size(), 3);
  EXPECT_TRUE(paths.find(dir_path) != paths.end());
  EXPECT_TRUE(paths.find(test1_path) != paths.end());
  EXPECT_TRUE(paths.find(test2_path) != paths.end());
}

TEST(OpenDALOptionsTest, ReadOptions) {
  opendal::Operator op("memory");
  op.Write("read_options", "0123456789");

  opendal::ReadOptions options;
  options.range = opendal::ReadRange::Range(2, 5);
  EXPECT_EQ(op.Read("read_options", options), "234");

  options.range = opendal::ReadRange::Offset(7);
  EXPECT_EQ(op.Read("read_options", options), "789");

  options.range = opendal::ReadRange::Suffix(2);
  EXPECT_EQ(op.Read("read_options", options), "89");
}

TEST(OpenDALOptionsTest, ReadLimit) {
  using ::testing::StartsWith;
  using ::testing::ThrowsMessage;

  opendal::Operator op("memory");
  op.Write("file", "abcdef");
  opendal::ReadOptions options;
  options.limit = 2;
  EXPECT_EQ(op.Read("file", options), "ab");
  options.range = opendal::ReadRange::Suffix(4);
  EXPECT_EQ(op.Read("file", options), "cd");
  options.range = opendal::ReadRange::Range(5, 9);
  EXPECT_EQ(op.Read("file", options), "f");
  options.range = opendal::ReadRange::Offset(6);
  EXPECT_THAT([&] { op.Read("file", options); },
              ThrowsMessage<std::exception>(StartsWith("RangeNotSatisfied")));

  options.limit = 0;
  EXPECT_TRUE(op.Read("missing", options).empty());
  const auto invalid =
      ThrowsMessage<std::exception>(StartsWith("ConfigInvalid"));
  options.chunk = 1;
  EXPECT_THAT([&] { op.Read("file", options); }, invalid);
  options.chunk = 0;
  options.concurrent = 2;
  EXPECT_THAT([&] { op.Read("file", options); }, invalid);
}

TEST(OpenDALOptionsTest, ReadRejectsUnsupportedVersionConditions) {
  using ::testing::StartsWith;
  using ::testing::ThrowsMessage;

  opendal::Operator op("memory");
  ASSERT_FALSE(op.Info().read_with_if_version_match);
  ASSERT_FALSE(op.Info().read_with_if_version_not_match);
  op.Write("file", "data");
  const auto unsupported =
      ThrowsMessage<std::exception>(StartsWith("Unsupported"));
  opendal::ReadOptions options;
  options.if_version_match = "v1";
  EXPECT_THAT([&] { op.Read("file", options); }, unsupported);
  options.if_version_match.reset();
  options.if_version_not_match = "v1";
  EXPECT_THAT([&] { op.Read("file", options); }, unsupported);
}

TEST(OpenDALOptionsTest, ReaderOptions) {
  opendal::Operator op("memory");
  op.Write("reader_options", "0123456789");

  opendal::ReaderOptions options;
  options.content_length_hint = 10;
  options.concurrent = 2;
  options.chunk = 4;
  options.prefetch = 1;

  auto reader = op.GetReader("reader_options", options);
  std::string data(4, 0);
  EXPECT_EQ(reader.Read(data.data(), data.size()), 4);
  EXPECT_EQ(data, "0123");
}

TEST(OpenDALOptionsTest, WriteOptions) {
  opendal::Operator op("memory");

  opendal::WriteOptions options;
  options.cache_control = "max-age=60";
  options.content_type = "text/plain";
  options.content_disposition = "inline";
  options.content_encoding = "identity";
  options.content_language = "fr-CA, en";
  options.user_metadata = std::unordered_map<std::string, std::string>{
      {"owner", "cpp-test"},
  };
  options.if_not_exists = true;
  options.concurrent = 2;
  options.chunk = 1024;

  op.Write("write_options", "hello", options);

  auto metadata = op.Stat("write_options");
  ASSERT_TRUE(metadata.cache_control.has_value());
  EXPECT_EQ(*metadata.cache_control, "max-age=60");
  ASSERT_TRUE(metadata.content_type.has_value());
  EXPECT_EQ(*metadata.content_type, "text/plain");
  ASSERT_TRUE(metadata.content_disposition.has_value());
  EXPECT_EQ(*metadata.content_disposition, "inline");
  ASSERT_TRUE(metadata.content_encoding.has_value());
  EXPECT_EQ(*metadata.content_encoding, "identity");
  EXPECT_EQ(metadata.ContentLanguage(), "fr-CA, en");

  EXPECT_THROW(op.Write("write_options", "overwrite", options), std::exception);
}

TEST(OpenDALOptionsTest, WriterOptions) {
  opendal::Operator op("memory");

  opendal::WriteOptions options;
  options.content_type = "application/octet-stream";
  options.content_language = "es-MX";
  options.chunk = 1024;

  auto writer = op.GetWriter("writer_options", options);
  writer.Write("hello ");
  writer.Write("world");
  writer.Close();

  EXPECT_EQ(op.Read("writer_options"), "hello world");
  auto metadata = op.Stat("writer_options");
  ASSERT_TRUE(metadata.content_type.has_value());
  EXPECT_EQ(*metadata.content_type, "application/octet-stream");
  EXPECT_EQ(metadata.ContentLanguage(), "es-MX");
}

TEST(OpenDALOptionsTest, CopyMetadataRequiresReplacement) {
  using ::testing::AllOf;
  using ::testing::HasSubstr;
  using ::testing::StartsWith;
  using ::testing::ThrowsMessage;

  opendal::Operator op("memory");
  op.Write("source", "original");
  op.Write("destination", "existing");

  opendal::CopyOptions user_metadata;
  user_metadata.user_metadata.emplace();
  opendal::CopyOptions content_type;
  content_type.content_type = "";
  opendal::CopyOptions content_language;
  content_language.content_language = "fr-CA";
  opendal::CopyOptions content_disposition;
  content_disposition.content_disposition = "inline";
  opendal::CopyOptions content_encoding;
  content_encoding.content_encoding = "identity";
  opendal::CopyOptions cache_control;
  cache_control.cache_control = "no-store";

  const std::pair<const char *, opendal::CopyOptions> cases[] = {
      {"user_metadata", user_metadata},
      {"content_type", content_type},
      {"content_language", content_language},
      {"content_disposition", content_disposition},
      {"content_encoding", content_encoding},
      {"cache_control", cache_control},
  };
  const auto invalid = ThrowsMessage<std::exception>(
      AllOf(StartsWith("ConfigInvalid"), HasSubstr("replace_metadata")));
  for (const auto &item : cases) {
    SCOPED_TRACE(item.first);
    const auto &options = item.second;
    EXPECT_THAT([&] { op.Copy("source", "destination", options); }, invalid);
    EXPECT_THAT([&] { op.Copy("source", "source", options); }, invalid);
  }
  EXPECT_EQ(op.Read("source"), "original");
  EXPECT_EQ(op.Read("destination"), "existing");
}

TEST(OpenDALOptionsTest, ListOptions) {
  opendal::Operator op("memory");
  op.CreateDir("list_options/");
  op.CreateDir("list_options/nested/");
  op.Write("list_options/nested/marker", "hello");
  op.Write("list_options/nested/result", "hello");

  opendal::ListOptions options;
  options.recursive = true;
  options.limit = 16;
  options.start_after = "list_options/nested/marker";

  auto entries = op.List("list_options/", options);
  std::unordered_set<std::string> paths;
  for (const auto &entry : entries) {
    paths.insert(entry.path);
  }
  EXPECT_THAT(paths,
              ::testing::UnorderedElementsAre("list_options/nested/result"));

  auto lister = op.GetLister("list_options/", options);
  paths.clear();
  for (const auto &entry : lister) {
    paths.insert(entry.path);
  }
  EXPECT_THAT(paths,
              ::testing::UnorderedElementsAre("list_options/nested/result"));
}

TEST(OpenDALOptionsTest, ListGlobMatchesFilesAndDirectories) {
  using ::testing::UnorderedElementsAre;

  opendal::Operator op("memory");
  op.CreateDir("glob/");
  op.CreateDir("glob/nested/");
  op.Write("glob/a.txt", "a");
  op.Write("glob/b.log", "b");
  op.Write("glob/nested/c.txt", "c");

  const auto check = [&](const char *pattern, const auto &expected) {
    SCOPED_TRACE(pattern);
    opendal::ListOptions options;
    options.glob = pattern;

    std::vector<std::string> paths;
    for (const auto &entry : op.List("glob/", options)) {
      paths.push_back(entry.path);
    }
    EXPECT_THAT(paths, expected);

    paths.clear();
    for (const auto &entry : op.GetLister("glob/", options)) {
      paths.push_back(entry.path);
    }
    EXPECT_THAT(paths, expected);
  };

  check("*.txt", UnorderedElementsAre("glob/a.txt"));
  check("**/*.txt", UnorderedElementsAre("glob/a.txt", "glob/nested/c.txt"));
  check("*/", UnorderedElementsAre("glob/nested/"));
}

TEST(OpenDALOptionsTest, ListRejectsInvalidGlob) {
  using ::testing::StartsWith;
  using ::testing::ThrowsMessage;

  opendal::Operator op("memory");
  for (const char *pattern : {"", "[unclosed"}) {
    SCOPED_TRACE(pattern);
    opendal::ListOptions options;
    options.glob = pattern;
    EXPECT_THAT([&] { op.List("/", options); },
                ThrowsMessage<std::exception>(StartsWith("ConfigInvalid")));
    EXPECT_THAT([&] { op.GetLister("/", options); },
                ThrowsMessage<std::exception>(StartsWith("ConfigInvalid")));
  }
}

TEST(OpenDALOptionsTest, ListRejectsUnsupportedGlob) {
  using ::testing::AllOf;
  using ::testing::HasSubstr;
  using ::testing::StartsWith;
  using ::testing::ThrowsMessage;

  auto op = NewOperatorWithCapabilityOverrides(
      "memory", {}, opendal::DefaultBehaviorLayerOptions(),
      "list_with_glob=false");
  EXPECT_FALSE(op.Info().list_with_glob);
  opendal::ListOptions options;
  options.glob = "*.txt";
  const auto unsupported_glob = ThrowsMessage<std::exception>(
      AllOf(StartsWith("Unsupported"), HasSubstr("with the arguments glob")));
  EXPECT_THAT([&] { op.List("/", options); }, unsupported_glob);
  EXPECT_THAT([&] { op.GetLister("/", options); }, unsupported_glob);
}

TEST(OpenDALOptionsTest, ListOptionsUnsupportedByService) {
  using ::testing::HasSubstr;
  using ::testing::ThrowsMessage;

  opendal::Operator op("dashmap");
  op.Write("list_unsupported/file", "hello");

  for (bool recursive : {false, true}) {
    opendal::ListOptions start_after;
    start_after.start_after = "list_unsupported/file";
    start_after.recursive = recursive;
    EXPECT_THAT([&] { op.List("list_unsupported/", start_after); },
                ThrowsMessage<std::exception>(
                    HasSubstr("list with the arguments start_after")));
  }

  opendal::ListOptions versions;
  versions.versions = true;
  EXPECT_THAT([&] { op.List("list_unsupported/", versions); },
              ThrowsMessage<std::exception>(
                  HasSubstr("list with the arguments versions")));

  opendal::ListOptions deleted;
  deleted.deleted = true;
  EXPECT_THAT([&] { op.List("list_unsupported/", deleted); },
              ThrowsMessage<std::exception>(
                  HasSubstr("list with the arguments deleted")));
}

TEST(OpenDALOptionsTest, DeleteOptions) {
  opendal::Operator op("memory");
  op.CreateDir("delete_options/");
  op.Write("delete_options/file", "hello");

  opendal::DeleteOptions options;
  options.recursive = true;
  op.Remove("delete_options/", options);

  EXPECT_FALSE(op.Exists("delete_options/file"));
}

TEST(OpenDALDeleterTest, RemovesOnlyExplicitPaths) {
  opendal::Operator op("memory");
  std::vector<std::string> paths;
  for (int index = 0; index < 8; ++index) {
    auto path = "batch/file_" + std::to_string(index);
    op.Write(path, "hello");
    EXPECT_TRUE(op.Exists(path));
    paths.push_back(path);
  }

  op.Write("batch/file_10", "keep");
  auto deleter = op.GetDeleter();
  for (const auto &path : paths) {
    deleter.Remove(path);
  }
  deleter.Close();

  for (const auto &path : paths) {
    EXPECT_FALSE(op.Exists(path));
  }
  EXPECT_EQ(op.Read("batch/file_10"), "keep");
}

TEST(OpenDALOptionsTest, StatOptions) {
  opendal::Operator op("memory");
  op.Write("stat_options", "hello");

  opendal::StatOptions stat_options;
  auto metadata = op.Stat("stat_options", stat_options);
  EXPECT_EQ(metadata.content_length, 5);
}

TEST(OpenDALReaderTest, ReadAndReadAtValidateArguments) {
  opendal::Operator op("memory");
  op.Write("reader_validation", "hello");

  auto reader = op.GetReader("reader_validation");
  char buf[4] = {};

  EXPECT_THROW(reader.Read(buf, -1), std::invalid_argument);
  EXPECT_THROW(reader.ReadAt(buf, -1, 0), std::invalid_argument);
  EXPECT_THROW(reader.Read(nullptr, 1), std::invalid_argument);
  EXPECT_THROW(reader.ReadAt(nullptr, 1, 0), std::invalid_argument);
  EXPECT_THROW(reader.Read(nullptr, -1), std::invalid_argument);
  EXPECT_THROW(reader.ReadAt(nullptr, -1, 0), std::invalid_argument);

  EXPECT_EQ(reader.Read(nullptr, 0), 0);
  EXPECT_EQ(reader.Read(buf, 0), 0);
  EXPECT_EQ(reader.ReadAt(nullptr, 0, 0), 0);
  EXPECT_EQ(reader.ReadAt(buf, 0, 0), 0);
  EXPECT_EQ(reader.Seek(0, std::ios::cur), 0);

  // Reader stays usable after rejected and zero-length reads.
  EXPECT_EQ(reader.Read(buf, sizeof(buf)), 4);
  EXPECT_EQ(std::string_view(buf, 4), "hell");
}

TEST(OpenDALReaderTest, ReaderStreamSeekCurWithinBuffer) {
  opendal::Operator op("memory");
  op.Write("seek_cur_buf", "0123456789");

  opendal::ReaderStream stream(op.GetReader("seek_cur_buf"));

  char buf[2] = {};
  stream.read(buf, 2);
  ASSERT_TRUE(!!stream);
  EXPECT_EQ(std::string_view(buf, 2), "01");
  EXPECT_EQ(stream.tellg(), 2);

  // Seek forward within the unread buffered bytes.
  stream.seekg(3, std::ios::cur);
  ASSERT_TRUE(!!stream);
  EXPECT_EQ(stream.tellg(), 5);
  EXPECT_EQ(stream.get(), '5');
  EXPECT_EQ(stream.tellg(), 6);

  // Seek backward within the buffered bytes.
  stream.seekg(-1, std::ios::cur);
  ASSERT_TRUE(!!stream);
  EXPECT_EQ(stream.tellg(), 5);
  EXPECT_EQ(stream.get(), '5');
  EXPECT_EQ(stream.tellg(), 6);

  stream.seekg(-5, std::ios::cur);
  ASSERT_TRUE(!!stream);
  EXPECT_EQ(stream.tellg(), 1);
  EXPECT_EQ(stream.get(), '1');
  EXPECT_EQ(stream.tellg(), 2);

  // seekpos delegates to absolute positioning within the buffer.
  stream.seekg(std::streampos(4));
  ASSERT_TRUE(!!stream);
  EXPECT_EQ(stream.tellg(), 4);
  EXPECT_EQ(stream.get(), '4');
  EXPECT_EQ(stream.tellg(), 5);

  // Seek to exact buffer end (EOF).
  stream.seekg(5, std::ios::cur);
  ASSERT_TRUE(!!stream);
  EXPECT_EQ(stream.tellg(), 10);
  EXPECT_EQ(stream.peek(), std::char_traits<char>::eof());
  stream.clear();
  EXPECT_EQ(stream.tellg(), 10);
}

TEST(OpenDALReaderTest, ReaderStreamTellgAtEof) {
  opendal::Operator op("memory");
  op.Write("eof_test", "0123456789");

  {
    opendal::ReaderStream stream(op.GetReader("eof_test"));
    std::string content(std::istreambuf_iterator<char>{stream}, {});
    EXPECT_EQ(content, "0123456789");
    EXPECT_EQ(stream.tellg(), 10);

    // Repeated underflow/peek/get calls at EOF must not advance tellg().
    for (int i = 0; i < 3; ++i) {
      EXPECT_EQ(stream.peek(), std::char_traits<char>::eof());
      stream.clear();
      EXPECT_EQ(stream.tellg(), 10);
    }
    EXPECT_EQ(stream.get(), std::char_traits<char>::eof());
    stream.clear();
    EXPECT_EQ(stream.tellg(), 10);

    // Relative seek backward from EOF works.
    stream.seekg(-2, std::ios::cur);
    ASSERT_TRUE(!!stream);
    EXPECT_EQ(stream.tellg(), 8);
    char tail[2] = {};
    stream.read(tail, 2);
    ASSERT_TRUE(!!stream);
    EXPECT_EQ(std::string_view(tail, 2), "89");
    EXPECT_EQ(stream.tellg(), 10);
  }

  {
    // Reading past EOF leaves tellg() at content length after clear().
    opendal::ReaderStream stream(op.GetReader("eof_test"));
    char buf[20] = {};
    stream.read(buf, sizeof(buf));
    EXPECT_EQ(stream.gcount(), 10);
    EXPECT_TRUE(stream.eof());
    EXPECT_TRUE(stream.fail());
    stream.clear();
    EXPECT_EQ(stream.tellg(), 10);
  }

  {
    op.Write("empty_test", "");
    opendal::ReaderStream stream(op.GetReader("empty_test"));
    EXPECT_EQ(stream.tellg(), 0);
    EXPECT_EQ(stream.peek(), std::char_traits<char>::eof());
    stream.clear();
    EXPECT_EQ(stream.tellg(), 0);
  }
}

TEST(OpenDALReaderTest, ReaderStreamFromNonZeroReaderPosition) {
  opendal::Operator op("memory");
  op.Write("nonzero_reader", "0123456789");

  {
    auto reader = op.GetReader("nonzero_reader");
    char prefix[3] = {};
    ASSERT_EQ(reader.Read(prefix, 3), 3);
    EXPECT_EQ(std::string_view(prefix, 3), "012");

    opendal::ReaderStream stream(std::move(reader));
    EXPECT_EQ(stream.tellg(), 3);

    char next[2] = {};
    stream.read(next, 2);
    ASSERT_TRUE(!!stream);
    EXPECT_EQ(std::string_view(next, 2), "34");
    EXPECT_EQ(stream.tellg(), 5);

    stream.seekg(2, std::ios::cur);
    ASSERT_TRUE(!!stream);
    EXPECT_EQ(stream.tellg(), 7);
    EXPECT_EQ(stream.get(), '7');
    EXPECT_EQ(stream.tellg(), 8);

    // Seek earlier than the ReaderStream's starting offset.
    stream.seekg(-6, std::ios::cur);
    ASSERT_TRUE(!!stream);
    EXPECT_EQ(stream.tellg(), 2);
    stream.read(next, 2);
    ASSERT_TRUE(!!stream);
    EXPECT_EQ(std::string_view(next, 2), "23");
  }

  {
    auto reader = op.GetReader("nonzero_reader");
    ASSERT_EQ(reader.Seek(6, std::ios::beg), 6);

    opendal::ReaderStream stream(std::move(reader));
    EXPECT_EQ(stream.tellg(), 6);
    std::string rest(std::istreambuf_iterator<char>{stream}, {});
    EXPECT_EQ(rest, "6789");
    EXPECT_EQ(stream.tellg(), 10);
  }
}

TEST(OpenDALReaderTest, ReaderStreamSeekBegEndErrorsAndAcrossBuffers) {
  opendal::Operator op("memory");
  constexpr std::size_t kSize = 20000;
  std::string data(kSize, '\0');
  for (std::size_t i = 0; i < kSize; ++i) {
    data[i] = static_cast<char>((i * 31 + 7) & 0x7f);
  }
  op.Write("large_seek", data);

  opendal::ReaderStream stream(op.GetReader("large_seek"));

  // Fill initial 8192-byte buffer by reading 100 bytes.
  std::string chunk(100, '\0');
  stream.read(chunk.data(), chunk.size());
  ASSERT_TRUE(!!stream);
  EXPECT_EQ(chunk, data.substr(0, 100));
  EXPECT_EQ(stream.tellg(), 100);

  // Seek forward across the 8192-byte buffer boundary via cur.
  stream.seekg(10000, std::ios::cur);
  ASSERT_TRUE(!!stream);
  EXPECT_EQ(stream.tellg(), 10100);
  chunk.resize(16);
  stream.read(chunk.data(), chunk.size());
  ASSERT_TRUE(!!stream);
  EXPECT_EQ(chunk, data.substr(10100, 16));
  EXPECT_EQ(stream.tellg(), 10116);

  // Seek backward across the buffer boundary via cur.
  stream.seekg(-5000, std::ios::cur);
  ASSERT_TRUE(!!stream);
  EXPECT_EQ(stream.tellg(), 5116);
  stream.read(chunk.data(), chunk.size());
  ASSERT_TRUE(!!stream);
  EXPECT_EQ(chunk, data.substr(5116, 16));
  EXPECT_EQ(stream.tellg(), 5132);

  // Seek via beg and end.
  stream.seekg(0, std::ios::beg);
  ASSERT_TRUE(!!stream);
  EXPECT_EQ(stream.tellg(), 0);
  stream.read(chunk.data(), chunk.size());
  ASSERT_TRUE(!!stream);
  EXPECT_EQ(chunk, data.substr(0, 16));

  stream.seekg(19984, std::ios::beg);
  ASSERT_TRUE(!!stream);
  EXPECT_EQ(stream.tellg(), 19984);
  stream.read(chunk.data(), chunk.size());
  ASSERT_TRUE(!!stream);
  EXPECT_EQ(chunk, data.substr(19984, 16));

  stream.seekg(-12, std::ios::end);
  ASSERT_TRUE(!!stream);
  EXPECT_EQ(stream.tellg(), 19988);
  std::string tail(12, '\0');
  stream.read(tail.data(), tail.size());
  ASSERT_TRUE(!!stream);
  EXPECT_EQ(tail, data.substr(19988, 12));

  stream.seekg(0, std::ios::end);
  ASSERT_TRUE(!!stream);
  EXPECT_EQ(stream.tellg(), static_cast<std::streampos>(kSize));
  EXPECT_EQ(stream.peek(), std::char_traits<char>::eof());
  stream.clear();
  EXPECT_EQ(stream.tellg(), static_cast<std::streampos>(kSize));

  // Invalid seeks must set failbit (not badbit) and preserve position/buffer.
  stream.seekg(500, std::ios::beg);
  ASSERT_TRUE(!!stream);
  std::string probe(4, '\0');
  stream.read(probe.data(), probe.size());
  ASSERT_TRUE(!!stream);
  EXPECT_EQ(probe, data.substr(500, 4));
  EXPECT_EQ(stream.tellg(), 504);

  stream.seekg(-1, std::ios::beg);
  EXPECT_TRUE(stream.fail());
  EXPECT_FALSE(stream.bad());
  stream.clear();
  EXPECT_EQ(stream.tellg(), 504);
  EXPECT_EQ(stream.get(), static_cast<unsigned char>(data[504]));

  stream.seekg(-600, std::ios::cur);
  EXPECT_TRUE(stream.fail());
  EXPECT_FALSE(stream.bad());
  stream.clear();
  EXPECT_EQ(stream.tellg(), 505);
  EXPECT_EQ(stream.get(), static_cast<unsigned char>(data[505]));

  stream.seekg(-static_cast<std::streamoff>(kSize) - 1, std::ios::end);
  EXPECT_TRUE(stream.fail());
  EXPECT_FALSE(stream.bad());
  stream.clear();
  EXPECT_EQ(stream.tellg(), 506);
  EXPECT_EQ(stream.get(), static_cast<unsigned char>(data[506]));

  stream.seekg(std::streampos(-1));
  EXPECT_TRUE(stream.fail());
  EXPECT_FALSE(stream.bad());
  stream.clear();
  EXPECT_EQ(stream.tellg(), 507);

  EXPECT_EQ(stream.rdbuf()->pubseekoff(0, std::ios::beg, std::ios::out),
            std::streampos(-1));
  EXPECT_EQ(stream.tellg(), 507);

  stream.seekg((std::numeric_limits<std::streamoff>::max)(), std::ios::cur);
  EXPECT_TRUE(stream.fail());
  EXPECT_FALSE(stream.bad());
  stream.clear();
  EXPECT_EQ(stream.tellg(), 507);

  stream.seekg((std::numeric_limits<std::streamoff>::max)(), std::ios::end);
  EXPECT_TRUE(stream.fail());
  EXPECT_FALSE(stream.bad());
  stream.clear();
  EXPECT_EQ(stream.tellg(), 507);
  EXPECT_EQ(stream.get(), static_cast<unsigned char>(data[507]));
}

TEST(OpenDALHandleTest, DefaultConstructedOperatorThrows) {
  opendal::Operator op;
  EXPECT_FALSE(op.Available());

  EXPECT_THROW(op.Read("a"), std::logic_error);
  EXPECT_THROW(op.Read("a", opendal::ReadOptions{}), std::logic_error);
  EXPECT_THROW(op.Write("a", "data"), std::logic_error);
  EXPECT_THROW(op.Write("a", "data", opendal::WriteOptions{}),
               std::logic_error);
  EXPECT_THROW(op.Exists("a"), std::logic_error);
  EXPECT_THROW(op.CreateDir("dir/"), std::logic_error);
  EXPECT_THROW(op.Copy("a", "b"), std::logic_error);
  EXPECT_THROW(op.Copy("a", "b", opendal::CopyOptions{}), std::logic_error);
  EXPECT_THROW(op.Compose({"a", "b"}, "out"), std::logic_error);
  EXPECT_THROW(op.Compose({"a", "b"}, "out", opendal::ComposeOptions{}),
               std::logic_error);
  EXPECT_THROW(op.ComposeSources({{"a"}, {"b"}}, "out"), std::logic_error);
  EXPECT_THROW(
      op.ComposeSources({{"a"}, {"b"}}, "out", opendal::ComposeOptions{}),
      std::logic_error);
  EXPECT_THROW(op.Rename("a", "b"), std::logic_error);
  EXPECT_THROW(op.Rename("a", "b", opendal::RenameOptions{}), std::logic_error);
  EXPECT_THROW(op.Restore("a"), std::logic_error);
  EXPECT_THROW(op.Restore("a", opendal::RestoreOptions{}), std::logic_error);
  EXPECT_THROW(op.Remove("a"), std::logic_error);
  EXPECT_THROW(op.Remove("a", opendal::DeleteOptions{}), std::logic_error);
  EXPECT_THROW(op.GetDeleter(), std::logic_error);
  EXPECT_THROW(op.GetDeleter(opendal::DeleterOptions{}), std::logic_error);
  EXPECT_THROW(op.Stat("a"), std::logic_error);
  EXPECT_THROW(op.Stat("a", opendal::StatOptions{}), std::logic_error);
  EXPECT_THROW(op.List("dir/"), std::logic_error);
  EXPECT_THROW(op.List("dir/", opendal::ListOptions{}), std::logic_error);
  EXPECT_THROW(op.GetLister("dir/"), std::logic_error);
  EXPECT_THROW(op.GetLister("dir/", opendal::ListOptions{}), std::logic_error);
  EXPECT_THROW(op.GetReader("a"), std::logic_error);
  EXPECT_THROW(op.GetReader("a", opendal::ReaderOptions{}), std::logic_error);
  EXPECT_THROW(op.GetWriter("a"), std::logic_error);
  EXPECT_THROW(op.GetWriter("a", opendal::WriteOptions{}), std::logic_error);
  EXPECT_THROW(op.Info(), std::logic_error);
}

TEST(OpenDALHandleTest, MovedFromHandlesThrowAndMovedToHandlesWork) {
  opendal::Operator src("memory");
  ASSERT_TRUE(src.Available());

  // Move construction
  opendal::Operator moved(std::move(src));
  EXPECT_FALSE(src.Available());
  EXPECT_TRUE(moved.Available());
  EXPECT_THROW(src.Exists("a"), std::logic_error);
  EXPECT_THROW(src.GetDeleter(), std::logic_error);
  EXPECT_THROW(src.Restore("a"), std::logic_error);
  EXPECT_THROW(src.Restore("a", opendal::RestoreOptions{}), std::logic_error);
  EXPECT_THROW(src.Compose({"a", "b"}, "out"), std::logic_error);
  EXPECT_THROW(src.Compose({"a", "b"}, "out", opendal::ComposeOptions{}),
               std::logic_error);
  EXPECT_THROW(src.ComposeSources({{"a"}, {"b"}}, "out"), std::logic_error);
  EXPECT_THROW(
      src.ComposeSources({{"a"}, {"b"}}, "out", opendal::ComposeOptions{}),
      std::logic_error);
  EXPECT_THROW(src.Info(), std::logic_error);

  // Move assignment
  opendal::Operator op;
  op = std::move(moved);
  EXPECT_FALSE(moved.Available());
  EXPECT_TRUE(op.Available());
  EXPECT_THROW(moved.Stat("a"), std::logic_error);
  EXPECT_THROW(moved.GetDeleter(), std::logic_error);
  EXPECT_THROW(moved.Restore("a"), std::logic_error);
  EXPECT_THROW(moved.Restore("a", opendal::RestoreOptions{}), std::logic_error);
  EXPECT_THROW(moved.Compose({"a", "b"}, "out"), std::logic_error);
  EXPECT_THROW(moved.Compose({"a", "b"}, "out", opendal::ComposeOptions{}),
               std::logic_error);
  EXPECT_THROW(moved.ComposeSources({{"a"}, {"b"}}, "out"), std::logic_error);
  EXPECT_THROW(
      moved.ComposeSources({{"a"}, {"b"}}, "out", opendal::ComposeOptions{}),
      std::logic_error);

  op.Write("dir/file", "hello world");
  EXPECT_EQ(op.Read("dir/file"), "hello world");

  // Moved-from Reader
  {
    auto r1 = op.GetReader("dir/file");
    auto r2 = std::move(r1);
    char buf[5] = {};

    EXPECT_THROW(r1.Read(buf, sizeof(buf)), std::logic_error);
    EXPECT_THROW(r1.Read(nullptr, 0), std::logic_error);
    EXPECT_THROW(r1.ReadAt(buf, sizeof(buf), 0), std::logic_error);
    EXPECT_THROW(r1.ReadAt(nullptr, 0, 0), std::logic_error);
    EXPECT_THROW(r1.Seek(0, std::ios::cur), std::logic_error);
    EXPECT_THROW((void)opendal::ReaderStream(std::move(r1)), std::logic_error);

    ASSERT_EQ(r2.Read(buf, sizeof(buf)), 5);
    EXPECT_EQ(std::string_view(buf, 5), "hello");
  }

  // Moved-from Writer
  {
    auto w1 = op.GetWriter("dir/written");
    auto w2 = std::move(w1);

    EXPECT_THROW(w1.Write("abc"), std::logic_error);
    EXPECT_THROW(w1.Flush(), std::logic_error);
    EXPECT_THROW(w1.Close(), std::logic_error);

    w2.Write("committed");
    w2.Flush();
    w2.Close();
    EXPECT_EQ(op.Read("dir/written"), "committed");
  }

  // Moved-from Lister
  {
    auto l1 = op.GetLister("dir/");
    auto l2 = std::move(l1);

    EXPECT_THROW(l1.Next(), std::logic_error);
    EXPECT_THROW(l1.begin(), std::logic_error);

    std::unordered_set<std::string> paths;
    for (const auto &entry : l2) {
      paths.insert(entry.path);
    }
    EXPECT_TRUE(paths.find("dir/file") != paths.end());
    EXPECT_TRUE(paths.find("dir/written") != paths.end());
  }

  // Moved-from Deleter (move-only, no move assignment, noexcept destructor)
  {
    static_assert(!std::is_copy_constructible_v<opendal::Deleter>);
    static_assert(!std::is_copy_assignable_v<opendal::Deleter>);
    static_assert(std::is_nothrow_move_constructible_v<opendal::Deleter>);
    static_assert(!std::is_move_assignable_v<opendal::Deleter>);
    static_assert(std::is_nothrow_destructible_v<opendal::Deleter>);

    op.Write("dir/to_delete", "bye");
    auto d1 = op.GetDeleter();
    auto d2 = std::move(d1);

    EXPECT_THROW(d1.Remove("dir/to_delete"), std::logic_error);
    EXPECT_THROW(d1.Remove("dir/to_delete", opendal::DeleteOptions{}),
                 std::logic_error);
    EXPECT_THROW(d1.Close(), std::logic_error);

    EXPECT_TRUE(op.Exists("dir/to_delete"));
    d2.Remove("dir/to_delete");
    d2.Close();
    EXPECT_FALSE(op.Exists("dir/to_delete"));
  }
}

TEST(OpenDALDeleterTest, FailedCloseRetainsHandleForRetry) {
  using ::testing::AllOf;
  using ::testing::HasSubstr;
  using ::testing::StartsWith;
  using ::testing::ThrowsMessage;

  FlakyDeleterOperator fixture(/*fail_delete_times=*/0, /*fail_close_times=*/1);
  auto &op = fixture.Op();
  op.Write("flaky_a", "a");
  op.Write("flaky_b", "b");

  {
    auto deleter = op.GetDeleter();
    deleter.Remove("flaky_a");
    deleter.Remove("flaky_b");

    // First Close fails with a transient error; the handle stays valid so the
    // caller can retry Close.
    EXPECT_THAT([&] { deleter.Close(); },
                ThrowsMessage<std::exception>(
                    AllOf(StartsWith("Unexpected"),
                          HasSubstr("transient close error"))));
    EXPECT_EQ(fixture.CloseCount(), 1U);
    EXPECT_EQ(fixture.DropCount(), 0U);
    EXPECT_TRUE(op.Exists("flaky_a"));
    EXPECT_TRUE(op.Exists("flaky_b"));

    // Retrying Close succeeds and commits the buffered deletions.
    EXPECT_NO_THROW(deleter.Close());
    EXPECT_EQ(fixture.CloseCount(), 2U);
    EXPECT_FALSE(op.Exists("flaky_a"));
    EXPECT_FALSE(op.Exists("flaky_b"));

    // Calling Close again after a successful Close stays valid.
    EXPECT_NO_THROW(deleter.Close());
    EXPECT_EQ(fixture.CloseCount(), 3U);
  }

  // Destructor frees resources without invoking Close again.
  EXPECT_EQ(fixture.DropCount(), 1U);
  EXPECT_EQ(fixture.CloseCount(), 3U);
}

TEST(OpenDALDeleterTest, DestructorReleasesWithoutCallingClose) {
  FlakyDeleterOperator fixture(/*fail_delete_times=*/0, /*fail_close_times=*/1);
  auto &op = fixture.Op();
  op.Write("unclosed", "data");

  {
    auto deleter = op.GetDeleter();
    deleter.Remove("unclosed");
  }

  EXPECT_EQ(fixture.CloseCount(), 0U);
  EXPECT_EQ(fixture.DropCount(), 1U);
}

TEST(OpenDALDeleterTest, GetDeleterForwardsConcurrentOption) {
  using ::testing::AllOf;
  using ::testing::HasSubstr;
  using ::testing::StartsWith;
  using ::testing::ThrowsMessage;

  const auto transient_delete = ThrowsMessage<std::exception>(
      AllOf(StartsWith("Unexpected"), HasSubstr("transient delete error")));

  // With concurrent 0 or 1, Remove invokes the backend deleter synchronously.
  for (const std::size_t concurrent : {std::size_t{0}, std::size_t{1}}) {
    FlakyDeleterOperator fixture(/*fail_delete_times=*/1,
                                 /*fail_close_times=*/0);
    auto &op = fixture.Op();
    op.Write("item", "data");

    opendal::DeleterOptions options;
    options.concurrent = concurrent;
    auto deleter = op.GetDeleter(options);

    EXPECT_THAT([&] { deleter.Remove("item"); }, transient_delete)
        << "concurrent=" << concurrent;
    EXPECT_EQ(fixture.DeleteCount(), 1U);
    EXPECT_TRUE(op.Exists("item"));
    EXPECT_NO_THROW(deleter.Close());
    EXPECT_TRUE(op.Exists("item"));
  }

  // With concurrent > 1, Remove accepts the entry asynchronously, the first
  // Close surfaces the background failure, and a second Close replays it.
  FlakyDeleterOperator concurrent_fixture(/*fail_delete_times=*/1,
                                          /*fail_close_times=*/0);
  FlakyDeleterOperator isolated_fixture(/*fail_delete_times=*/0,
                                        /*fail_close_times=*/0);

  {
    auto &op = concurrent_fixture.Op();
    op.Write("item", "data");

    opendal::DeleterOptions options;
    options.concurrent = 2;
    auto deleter = op.GetDeleter(options);

    EXPECT_NO_THROW(deleter.Remove("item"));
    EXPECT_THAT([&] { deleter.Close(); }, transient_delete);
    EXPECT_EQ(concurrent_fixture.DeleteCount(), 1U);
    EXPECT_TRUE(op.Exists("item"));

    EXPECT_NO_THROW(deleter.Close());
    EXPECT_EQ(concurrent_fixture.DeleteCount(), 2U);
    EXPECT_EQ(concurrent_fixture.CloseCount(), 1U);
    EXPECT_FALSE(op.Exists("item"));
  }

  // Separate fixtures keep independent failure budgets and counters.
  EXPECT_EQ(isolated_fixture.DeleteCount(), 0U);
  EXPECT_EQ(isolated_fixture.CloseCount(), 0U);
  isolated_fixture.Op().Write("other", "data");
  {
    auto deleter = isolated_fixture.Op().GetDeleter();
    EXPECT_NO_THROW(deleter.Remove("other"));
    EXPECT_NO_THROW(deleter.Close());
  }
  EXPECT_EQ(isolated_fixture.DeleteCount(), 1U);
  EXPECT_EQ(isolated_fixture.CloseCount(), 1U);
  EXPECT_EQ(isolated_fixture.DropCount(), 1U);
  EXPECT_FALSE(isolated_fixture.Op().Exists("other"));
  EXPECT_EQ(concurrent_fixture.DeleteCount(), 2U);
}

TEST(OpenDALRestoreTest, ForwardsDefaultAndExplicitOptions) {
  MockRestoreOperator fixture;
  MockRestoreOperator isolated;

  fixture.Op().Restore("dir/file");
  EXPECT_EQ(fixture.CallCount(), 1U);
  EXPECT_EQ(fixture.LastPath(), "dir/file");
  EXPECT_FALSE(fixture.LastVersion().has_value());
  EXPECT_FALSE(fixture.LastIfNotExists());

  opendal::RestoreOptions version_only;
  version_only.version = "v1";
  fixture.Op().Restore("dir/file", version_only);
  EXPECT_EQ(fixture.CallCount(), 2U);
  EXPECT_EQ(fixture.LastPath(), "dir/file");
  ASSERT_TRUE(fixture.LastVersion().has_value());
  EXPECT_EQ(*fixture.LastVersion(), "v1");
  EXPECT_FALSE(fixture.LastIfNotExists());

  // An explicit empty version string stays Some("") rather than None.
  opendal::RestoreOptions empty_version;
  empty_version.version = "";
  fixture.Op().Restore("dir/empty_ver", empty_version);
  EXPECT_EQ(fixture.CallCount(), 3U);
  EXPECT_EQ(fixture.LastPath(), "dir/empty_ver");
  ASSERT_TRUE(fixture.LastVersion().has_value());
  EXPECT_EQ(*fixture.LastVersion(), "");
  EXPECT_FALSE(fixture.LastIfNotExists());

  const opendal::RestoreOptions conditional{
      /*version=*/"v2",
      /*if_not_exists=*/true,
  };
  fixture.Op().Restore("dir/other", conditional);
  EXPECT_EQ(fixture.CallCount(), 4U);
  EXPECT_EQ(fixture.LastPath(), "dir/other");
  ASSERT_TRUE(fixture.LastVersion().has_value());
  EXPECT_EQ(*fixture.LastVersion(), "v2");
  EXPECT_TRUE(fixture.LastIfNotExists());

  // Separate fixtures keep independent call state.
  EXPECT_EQ(isolated.CallCount(), 0U);
}

TEST(OpenDALRestoreTest, ValidatesOptionsAndDirectoryPathsBeforeService) {
  using ::testing::StartsWith;
  using ::testing::ThrowsMessage;

  MockRestoreOperator fixture;

  opendal::RestoreOptions if_not_exists_without_version;
  if_not_exists_without_version.if_not_exists = true;
  EXPECT_THAT(
      [&] { fixture.Op().Restore("dir/file", if_not_exists_without_version); },
      ThrowsMessage<std::exception>(StartsWith("ConfigInvalid")));
  EXPECT_EQ(fixture.CallCount(), 0U);

  for (const std::string_view path : {"dir/", "/", ""}) {
    EXPECT_THAT([&] { fixture.Op().Restore(path); },
                ThrowsMessage<std::exception>(StartsWith("IsADirectory")))
        << path;
    EXPECT_THAT([&] { fixture.Op().Restore(path, opendal::RestoreOptions{}); },
                ThrowsMessage<std::exception>(StartsWith("IsADirectory")))
        << path;
  }
  EXPECT_EQ(fixture.CallCount(), 0U);
}

TEST(OpenDALRestoreTest, RespectsCapabilityGating) {
  using ::testing::AllOf;
  using ::testing::HasSubstr;
  using ::testing::StartsWith;
  using ::testing::ThrowsMessage;

  {
    MockRestoreOperator fixture(/*restore=*/false,
                                /*restore_with_version=*/false,
                                /*restore_with_if_not_exists=*/false);
    EXPECT_THAT([&] { fixture.Op().Restore("a"); },
                ThrowsMessage<std::exception>(StartsWith("Unsupported")));
    EXPECT_THAT([&] { fixture.Op().Restore("a", opendal::RestoreOptions{}); },
                ThrowsMessage<std::exception>(StartsWith("Unsupported")));
    EXPECT_EQ(fixture.CallCount(), 0U);
  }

  {
    MockRestoreOperator fixture(/*restore=*/true,
                                /*restore_with_version=*/false,
                                /*restore_with_if_not_exists=*/false);
    EXPECT_NO_THROW(fixture.Op().Restore("a"));
    EXPECT_EQ(fixture.CallCount(), 1U);

    opendal::RestoreOptions with_version;
    with_version.version = "v1";
    EXPECT_THAT([&] { fixture.Op().Restore("a", with_version); },
                ThrowsMessage<std::exception>(
                    AllOf(StartsWith("Unsupported"),
                          HasSubstr("with the arguments version."))));
    EXPECT_EQ(fixture.CallCount(), 1U);
  }

  {
    MockRestoreOperator fixture(/*restore=*/true,
                                /*restore_with_version=*/true,
                                /*restore_with_if_not_exists=*/false);
    opendal::RestoreOptions with_version;
    with_version.version = "v1";
    EXPECT_NO_THROW(fixture.Op().Restore("a", with_version));
    EXPECT_EQ(fixture.CallCount(), 1U);

    const opendal::RestoreOptions conditional{
        /*version=*/"v1",
        /*if_not_exists=*/true,
    };
    EXPECT_THAT([&] { fixture.Op().Restore("a", conditional); },
                ThrowsMessage<std::exception>(
                    AllOf(StartsWith("Unsupported"),
                          HasSubstr("with the arguments if_not_exists."))));
    EXPECT_EQ(fixture.CallCount(), 1U);
  }
}

TEST(OpenDALRestoreTest, PropagatesServiceErrors) {
  using ::testing::AllOf;
  using ::testing::HasSubstr;
  using ::testing::StartsWith;
  using ::testing::ThrowsMessage;

  MockRestoreOperator fixture;

  fixture.SetError("ConditionNotMatch", "object already exists");
  const opendal::RestoreOptions conditional{
      /*version=*/"v1",
      /*if_not_exists=*/true,
  };
  EXPECT_THAT(
      [&] { fixture.Op().Restore("a", conditional); },
      ThrowsMessage<std::exception>(AllOf(StartsWith("ConditionNotMatch"),
                                          HasSubstr("object already exists"))));
  EXPECT_EQ(fixture.CallCount(), 1U);

  fixture.SetError("NotFound", "deleted object missing");
  EXPECT_THAT(
      [&] { fixture.Op().Restore("missing"); },
      ThrowsMessage<std::exception>(
          AllOf(StartsWith("NotFound"), HasSubstr("deleted object missing"))));
  EXPECT_EQ(fixture.CallCount(), 2U);

  fixture.ClearError();
  EXPECT_NO_THROW(fixture.Op().Restore("a"));
  EXPECT_EQ(fixture.CallCount(), 3U);
}

TEST(OpenDALComposeTest, ForwardsDefaultAndExplicitOptionsAndMetadata) {
  MockComposeOperator fixture;
  MockComposeOperator isolated;
  fixture.SetResponseMetadata(42, "\"composed-etag\"", "composed-v1");

  // Braced initializer list resolves unambiguously to Compose(vector<string>).
  const auto default_meta =
      fixture.Op().Compose({"parts/0", "parts/0", "parts/1"}, "out/file");
  EXPECT_EQ(fixture.CallCount(), 1U);
  EXPECT_EQ(fixture.LastTarget(), "out/file");
  EXPECT_EQ(fixture.LastConcurrent(), 1U);
  EXPECT_FALSE(fixture.LastIfNotExists());
  EXPECT_FALSE(fixture.LastOption("cache_control").has_value());
  EXPECT_FALSE(fixture.LastUserMetadata().has_value());
  ASSERT_EQ(fixture.LastSources().size(), 3U);
  EXPECT_EQ(fixture.LastSources()[0].path, "parts/0");
  EXPECT_EQ(fixture.LastSources()[1].path, "parts/0");
  EXPECT_EQ(fixture.LastSources()[2].path, "parts/1");
  EXPECT_EQ(default_meta.ContentLength(), 42U);
  ASSERT_TRUE(default_meta.Etag().has_value());
  EXPECT_EQ(*default_meta.Etag(), "\"composed-etag\"");
  ASSERT_TRUE(default_meta.Version().has_value());
  EXPECT_EQ(*default_meta.Version(), "composed-v1");

  opendal::ComposeOptions dest_opts;
  dest_opts.cache_control = "max-age=60";
  dest_opts.content_type = "text/plain";
  dest_opts.content_disposition = "inline";
  dest_opts.content_encoding = "gzip";
  dest_opts.user_metadata =
      std::unordered_map<std::string, std::string>{{"k1", "v1"}, {"k2", "v2"}};
  dest_opts.if_match = "\"dst-match\"";
  dest_opts.if_none_match = "\"dst-none\"";
  dest_opts.if_version_match = "dst-v1";
  dest_opts.if_version_not_match = "dst-v0";
  dest_opts.if_not_exists = true;
  dest_opts.concurrent = 4;

  const auto meta = fixture.Op().Compose({"a", "b"}, "target", dest_opts);
  EXPECT_EQ(fixture.CallCount(), 2U);
  EXPECT_EQ(fixture.LastTarget(), "target");
  EXPECT_EQ(fixture.LastOption("cache_control"), "max-age=60");
  EXPECT_EQ(fixture.LastOption("content_type"), "text/plain");
  EXPECT_EQ(fixture.LastOption("content_disposition"), "inline");
  EXPECT_EQ(fixture.LastOption("content_encoding"), "gzip");
  ASSERT_TRUE(fixture.LastUserMetadata().has_value());
  EXPECT_EQ(*fixture.LastUserMetadata(), *dest_opts.user_metadata);
  EXPECT_EQ(fixture.LastOption("if_match"), "\"dst-match\"");
  EXPECT_EQ(fixture.LastOption("if_none_match"), "\"dst-none\"");
  EXPECT_EQ(fixture.LastOption("if_version_match"), "dst-v1");
  EXPECT_EQ(fixture.LastOption("if_version_not_match"), "dst-v0");
  EXPECT_TRUE(fixture.LastIfNotExists());
  EXPECT_EQ(fixture.LastConcurrent(), 4U);
  EXPECT_EQ(meta.CacheControl(), "max-age=60");
  EXPECT_EQ(meta.ContentType(), "text/plain");
  EXPECT_EQ(meta.ContentDisposition(), "inline");
  EXPECT_EQ(meta.ContentEncoding(), "gzip");
  ASSERT_TRUE(meta.UserMetadata().has_value());
  EXPECT_EQ(*meta.UserMetadata(), *dest_opts.user_metadata);

  // Explicit empty user_metadata stays set (Some({})) rather than absent.
  opendal::ComposeOptions empty_user_meta;
  empty_user_meta.user_metadata =
      std::unordered_map<std::string, std::string>{};
  fixture.Op().Compose({"a"}, "empty-meta", empty_user_meta);
  ASSERT_TRUE(fixture.LastUserMetadata().has_value());
  EXPECT_TRUE(fixture.LastUserMetadata()->empty());

  // ComposeSources forwards per-source options in order.
  opendal::ComposeSourceOptions src0_opts;
  src0_opts.version = "s0-v1";
  src0_opts.if_match = "\"s0-etag\"";
  opendal::ComposeSourceOptions src1_opts;
  src1_opts.version = "s1-v2";
  fixture.Op().ComposeSources({{"s0", src0_opts}, {"s1", src1_opts}, {"s2"}},
                              "combined");
  const auto sources = fixture.LastSources();
  ASSERT_EQ(sources.size(), 3U);
  EXPECT_EQ(sources[0].path, "s0");
  EXPECT_EQ(sources[0].version, "s0-v1");
  EXPECT_EQ(sources[0].if_match, "\"s0-etag\"");
  EXPECT_EQ(sources[1].path, "s1");
  EXPECT_EQ(sources[1].version, "s1-v2");
  EXPECT_FALSE(sources[1].if_match.has_value());
  EXPECT_EQ(sources[2].path, "s2");
  EXPECT_FALSE(sources[2].version.has_value());
  EXPECT_FALSE(sources[2].if_match.has_value());

  // Separate fixtures keep independent call state.
  EXPECT_EQ(isolated.CallCount(), 0U);
}

TEST(OpenDALComposeTest, IfNotChangedSelectsVersionOrVerbatimEtag) {
  using ::testing::StartsWith;
  using ::testing::ThrowsMessage;

  // Destination if_not_changed prefers version when supported.
  {
    MockComposeOperator fixture;
    opendal::Metadata snap;
    snap.version = "dst-v1";
    snap.etag = "\"dst-strong-etag\"";

    opendal::ComposeOptions opts;
    opts.if_not_changed = snap;
    fixture.Op().Compose({"a"}, "out", opts);
    EXPECT_EQ(fixture.LastOption("if_version_match"), "dst-v1");
    EXPECT_FALSE(fixture.LastOption("if_match").has_value());

    // Matching explicit if_version_match succeeds; conflicting fails before
    // reaching the backend.
    opts.if_version_match = "dst-v1";
    EXPECT_NO_THROW(fixture.Op().Compose({"a"}, "out", opts));

    opts.if_version_match = "dst-v2";
    const auto calls_before = fixture.CallCount();
    EXPECT_THAT([&] { fixture.Op().Compose({"a"}, "out", opts); },
                ThrowsMessage<std::exception>(StartsWith("ConditionNotMatch")));
    EXPECT_EQ(fixture.CallCount(), calls_before);
  }

  // Destination if_not_changed falls back to verbatim quoted strong ETag when
  // version matching is unsupported.
  {
    MockComposeCapabilities caps;
    caps.if_version_match = false;
    MockComposeOperator fixture(caps);

    opendal::Metadata snap;
    snap.version = "dst-v1";
    snap.etag = "\"quoted-strong-etag\"";

    opendal::ComposeOptions opts;
    opts.if_not_changed = snap;
    fixture.Op().Compose({"a"}, "out", opts);
    EXPECT_EQ(fixture.LastOption("if_match"), "\"quoted-strong-etag\"");
    EXPECT_FALSE(fixture.LastOption("if_version_match").has_value());

    // Weak ETag with version falls back to version -> Unsupported because
    // weak ETag must not be used as if_match.
    opendal::Metadata weak_with_ver;
    weak_with_ver.version = "dst-v1";
    weak_with_ver.etag = "W/\"weak-etag\"";
    opendal::ComposeOptions weak_ver_opts;
    weak_ver_opts.if_not_changed = weak_with_ver;
    EXPECT_THAT([&] { fixture.Op().Compose({"a"}, "out", weak_ver_opts); },
                ThrowsMessage<std::exception>(StartsWith("Unsupported")));

    // Weak ETag alone is rejected as ConfigInvalid (proving W/" survived FFI).
    opendal::Metadata weak_only;
    weak_only.etag = "W/\"weak-etag\"";
    opendal::ComposeOptions weak_opts;
    weak_opts.if_not_changed = weak_only;
    EXPECT_THAT([&] { fixture.Op().Compose({"a"}, "out", weak_opts); },
                ThrowsMessage<std::exception>(StartsWith("ConfigInvalid")));

    // Empty metadata is rejected as ConfigInvalid.
    opendal::ComposeOptions empty_opts;
    empty_opts.if_not_changed = opendal::Metadata{};
    EXPECT_THAT([&] { fixture.Op().Compose({"a"}, "out", empty_opts); },
                ThrowsMessage<std::exception>(StartsWith("ConfigInvalid")));
  }

  // Source if_not_changed prefers source version when supported, otherwise
  // verbatim strong ETag, and rejects weak ETag / conflicts.
  {
    MockComposeOperator fixture;
    opendal::Metadata src_snap;
    src_snap.version = "src-v1";
    src_snap.etag = "\"src-etag\"";

    opendal::ComposeSourceOptions src_opts;
    src_opts.if_not_changed = src_snap;
    fixture.Op().ComposeSources({{"a", src_opts}}, "out");
    ASSERT_EQ(fixture.LastSources().size(), 1U);
    EXPECT_EQ(fixture.LastSources()[0].version, "src-v1");
    EXPECT_FALSE(fixture.LastSources()[0].if_match.has_value());

    // Conflict with explicit source version fails with ConditionNotMatch.
    src_opts.version = "src-v2";
    EXPECT_THAT(
        [&] { fixture.Op().ComposeSources({{"a", src_opts}}, "out"); },
        ThrowsMessage<std::exception>(StartsWith("ConditionNotMatch")));
  }

  {
    MockComposeCapabilities caps;
    caps.source_version = false;
    MockComposeOperator fixture(caps);

    opendal::Metadata src_snap;
    src_snap.version = "src-v1";
    src_snap.etag = "\"src-quoted-etag\"";

    opendal::ComposeSourceOptions src_opts;
    src_opts.if_not_changed = src_snap;
    fixture.Op().ComposeSources({{"a", src_opts}}, "out");
    ASSERT_EQ(fixture.LastSources().size(), 1U);
    EXPECT_FALSE(fixture.LastSources()[0].version.has_value());
    EXPECT_EQ(fixture.LastSources()[0].if_match, "\"src-quoted-etag\"");

    // Weak ETag alone on source is rejected with ConfigInvalid.
    opendal::Metadata weak_only;
    weak_only.etag = "W/\"src-weak\"";
    opendal::ComposeSourceOptions weak_src;
    weak_src.if_not_changed = weak_only;
    EXPECT_THAT([&] { fixture.Op().ComposeSources({{"a", weak_src}}, "out"); },
                ThrowsMessage<std::exception>(StartsWith("ConfigInvalid")));
  }
}

TEST(OpenDALComposeTest, ValidatesPathsEmptySourcesCapabilitiesAndErrors) {
  using ::testing::AllOf;
  using ::testing::HasSubstr;
  using ::testing::StartsWith;
  using ::testing::ThrowsMessage;

  // Path validation and empty sources.
  {
    MockComposeOperator fixture;

    for (const std::string_view bad_target : {"dir/", "/", ""}) {
      EXPECT_THAT([&] { fixture.Op().Compose({"a"}, bad_target); },
                  ThrowsMessage<std::exception>(StartsWith("IsADirectory")))
          << bad_target;
    }
    EXPECT_EQ(fixture.CallCount(), 0U);

    EXPECT_THAT([&] { fixture.Op().Compose({}, "out"); },
                ThrowsMessage<std::exception>(StartsWith("ConfigInvalid")));
    EXPECT_THAT([&] { fixture.Op().ComposeSources({}, "out"); },
                ThrowsMessage<std::exception>(StartsWith("ConfigInvalid")));

    EXPECT_THAT([&] { fixture.Op().Compose({"dir/"}, "out"); },
                ThrowsMessage<std::exception>(StartsWith("IsADirectory")));
    EXPECT_THAT([&] { fixture.Op().Compose({"a", "out"}, "out"); },
                ThrowsMessage<std::exception>(StartsWith("IsSameFile")));
    EXPECT_THAT([&] { fixture.Op().ComposeSources({{"out"}}, "out"); },
                ThrowsMessage<std::exception>(StartsWith("IsSameFile")));
  }

  // Capability gating.
  {
    MockComposeCapabilities none{};
    none.compose = false;
    none.user_metadata = false;
    none.if_match = false;
    none.if_none_match = false;
    none.if_version_match = false;
    none.if_version_not_match = false;
    none.if_not_exists = false;
    none.source_version = false;
    none.source_if_match = false;
    MockComposeOperator fixture(none);

    EXPECT_THAT([&] { fixture.Op().Compose({"a"}, "out"); },
                ThrowsMessage<std::exception>(StartsWith("Unsupported")));
    EXPECT_EQ(fixture.CallCount(), 0U);
  }

  {
    MockComposeCapabilities basic{};
    basic.compose = true;
    basic.user_metadata = false;
    basic.if_match = false;
    basic.if_none_match = false;
    basic.if_version_match = false;
    basic.if_version_not_match = false;
    basic.if_not_exists = false;
    basic.source_version = false;
    basic.source_if_match = false;
    MockComposeOperator fixture(basic);

    EXPECT_NO_THROW(fixture.Op().Compose({"a"}, "out"));

    opendal::ComposeOptions um;
    um.user_metadata = std::unordered_map<std::string, std::string>{};
    EXPECT_THAT([&] { fixture.Op().Compose({"a"}, "out", um); },
                ThrowsMessage<std::exception>(
                    AllOf(StartsWith("Unsupported"),
                          HasSubstr("with the arguments user_metadata."))));

    opendal::ComposeOptions if_not_exists;
    if_not_exists.if_not_exists = true;
    EXPECT_THAT([&] { fixture.Op().Compose({"a"}, "out", if_not_exists); },
                ThrowsMessage<std::exception>(
                    AllOf(StartsWith("Unsupported"),
                          HasSubstr("with the arguments if_not_exists."))));

    opendal::ComposeSourceOptions sv;
    sv.version = "v1";
    EXPECT_THAT([&] { fixture.Op().ComposeSources({{"a", sv}}, "out"); },
                ThrowsMessage<std::exception>(StartsWith("Unsupported")));

    opendal::ComposeSourceOptions sim;
    sim.if_match = "\"e1\"";
    EXPECT_THAT([&] { fixture.Op().ComposeSources({{"a", sim}}, "out"); },
                ThrowsMessage<std::exception>(StartsWith("Unsupported")));
  }

  // Service error propagation.
  {
    MockComposeOperator fixture;
    fixture.SetError("ConditionNotMatch", "destination changed");
    EXPECT_THAT([&] { fixture.Op().Compose({"a"}, "out"); },
                ThrowsMessage<std::exception>(
                    AllOf(StartsWith("ConditionNotMatch"),
                          HasSubstr("destination changed"))));

    fixture.SetError("NotFound", "source missing");
    EXPECT_THAT([&] { fixture.Op().Compose({"a"}, "out"); },
                ThrowsMessage<std::exception>(
                    AllOf(StartsWith("NotFound"),
                          HasSubstr("source missing"))));

    fixture.SetError("Conflict", "concurrent compose conflict");
    EXPECT_THAT([&] { fixture.Op().Compose({"a"}, "out"); },
                ThrowsMessage<std::exception>(
                    AllOf(StartsWith("Conflict"),
                          HasSubstr("concurrent compose conflict"))));

    fixture.ClearError();
    EXPECT_NO_THROW(fixture.Op().Compose({"a"}, "out"));
  }

  // CapabilityOverrideLayer disables compose capabilities left-to-right.
  {
    auto op = NewOperatorWithCapabilityOverrides(
        "memory", {}, opendal::DefaultBehaviorLayerOptions(),
        "compose=true,compose_with_if_not_exists=true,"
        "compose=false,compose_with_if_not_exists=false");
    const auto cap = op.Info();
    EXPECT_FALSE(cap.compose);
    EXPECT_FALSE(cap.compose_with_if_not_exists);
    EXPECT_THAT([&] { op.Compose({"a"}, "out"); },
                ThrowsMessage<std::exception>(StartsWith("Unsupported")));
  }
}

TEST(OpenDALRestoreTest, CapabilityOverrideLayerUpdatesCapabilitiesAndHints) {
  using ::testing::StartsWith;
  using ::testing::ThrowsMessage;

  // Disabling native capabilities and storage hints updates Info()/GetHints()
  // and causes core to reject capability-gated options with Unsupported.
  {
    auto op = NewOperatorWithCapabilityOverrides(
        "memory", {}, opendal::DefaultBehaviorLayerOptions(),
        "read=false,write_with_if_not_exists=false,file_and_dir_coexist=false");
    EXPECT_FALSE(op.Info().read);
    EXPECT_FALSE(op.Info().write_with_if_not_exists);
    EXPECT_FALSE(op.GetHints().file_and_dir_coexist);
    opendal::WriteOptions write_opts;
    write_opts.if_not_exists = true;
    EXPECT_THAT([&] { op.Write("k", "v", write_opts); },
                ThrowsMessage<std::exception>(StartsWith("Unsupported")));
  }

  // Disabling restore capabilities left-to-right matches OPENDAL_TEST overrides
  // such as 0_silo_s3.
  {
    auto op = NewOperatorWithCapabilityOverrides(
        "memory", {}, opendal::DefaultBehaviorLayerOptions(),
        "restore=true,restore_with_version=true,"
        "restore_with_if_not_exists=true,"
        "restore=false,restore_with_version=false,"
        "restore_with_if_not_exists=false");
    const auto cap = op.Info();
    EXPECT_FALSE(cap.restore);
    EXPECT_FALSE(cap.restore_with_version);
    EXPECT_FALSE(cap.restore_with_if_not_exists);
    EXPECT_THAT([&] { op.Restore("k"); },
                ThrowsMessage<std::exception>(StartsWith("Unsupported")));
  }

  // The `__OPENDAL_TEST_UNSET__` sentinel and empty overrides leave
  // capabilities unchanged.
  for (const std::string_view unset_value : {"__OPENDAL_TEST_UNSET__", ""}) {
    auto op = NewOperatorWithCapabilityOverrides(
        "memory", {}, opendal::DefaultBehaviorLayerOptions(), unset_value);
    EXPECT_TRUE(op.Info().read) << unset_value;
  }

  // CleanupPathVersions deletes an existing path and ignores missing paths.
  {
    opendal::Operator op("memory");
    op.Write("cleanup_target", "data");
    ASSERT_TRUE(op.Exists("cleanup_target"));
    EXPECT_NO_THROW(CleanupPathVersions(op, "cleanup_target"));
    EXPECT_FALSE(op.Exists("cleanup_target"));
    EXPECT_NO_THROW(CleanupPathVersions(op, "cleanup_target"));
  }

  // Invalid override expressions fail fast with ConfigInvalid.
  EXPECT_THAT(
      [&] {
        NewOperatorWithCapabilityOverrides(
            "memory", {}, opendal::DefaultBehaviorLayerOptions(),
            "unknown_capability=false");
      },
      ThrowsMessage<std::exception>(StartsWith("ConfigInvalid")));
}

TEST(OpenDALDeleterTest, StreamListerEntriesIntoConcurrentDeleter) {
  opendal::Operator op("memory");
  const std::string dir_path = "stream_dir/";
  op.CreateDir(dir_path);

  std::vector<std::string> files;
  for (int i = 0; i < 6; ++i) {
    auto path = dir_path + "file_" + std::to_string(i);
    op.Write(path, "data");
    ASSERT_TRUE(op.Exists(path));
    files.push_back(std::move(path));
  }

  opendal::DeleterOptions options;
  options.concurrent = 2;
  auto deleter = op.GetDeleter(options);

  auto lister = op.GetLister(dir_path);
  for (const auto &entry : lister) {
    if (!entry.path.empty() && entry.path.back() == '/') {
      continue;
    }
    deleter.Remove(entry.path);
  }
  deleter.Close();

  for (const auto &path : files) {
    EXPECT_FALSE(op.Exists(path)) << path;
  }

  op.Remove(dir_path);
}

TEST(OpenDALReaderTest, SeekRejectsOverflowWithoutMutatingPosition) {
  opendal::Operator op("memory");
  op.Write("seek_overflow", "0123456789");

  auto reader = op.GetReader("seek_overflow");
  constexpr std::streamoff kMax = (std::numeric_limits<std::streamoff>::max)();

  ASSERT_EQ(reader.Seek(3, std::ios::beg), 3);

  // Seek past INT64_MAX from end must throw and keep position unchanged.
  EXPECT_THROW(reader.Seek(kMax, std::ios::end), std::exception);
  EXPECT_EQ(reader.Seek(0, std::ios::cur), 3);

  // Seek past INT64_MAX from current position must throw and keep position.
  EXPECT_THROW(reader.Seek(kMax, std::ios::cur), std::exception);
  EXPECT_EQ(reader.Seek(0, std::ios::cur), 3);

  // Seeking exactly to INT64_MAX is representable in std::streampos.
  EXPECT_EQ(reader.Seek(kMax, std::ios::beg), std::streampos(kMax));
  EXPECT_EQ(reader.Seek(0, std::ios::cur), std::streampos(kMax));

  // Advancing by 1 past INT64_MAX must throw and keep position at INT64_MAX.
  EXPECT_THROW(reader.Seek(1, std::ios::cur), std::exception);
  EXPECT_EQ(reader.Seek(0, std::ios::cur), std::streampos(kMax));

  // Reader stays usable after rejected seeks.
  ASSERT_EQ(reader.Seek(3, std::ios::beg), 3);
  char buf[4] = {};
  ASSERT_EQ(reader.Read(buf, sizeof(buf)), 4);
  EXPECT_EQ(std::string_view(buf, 4), "3456");
}

TEST(OpenDALListerTest, IteratorEqualityAndTraversal) {
  opendal::Operator op("memory");
  op.CreateDir("iter_dir/");
  op.Write("iter_dir/a", "1");
  op.Write("iter_dir/b", "2");

  auto lister = op.GetLister("iter_dir/");
  auto it = lister.begin();
  auto end = lister.end();

  EXPECT_TRUE(it == it);
  EXPECT_FALSE(it != it);
  EXPECT_TRUE(end == end);
  EXPECT_FALSE(end != end);
  EXPECT_TRUE(it != end);
  EXPECT_FALSE(it == end);
  EXPECT_TRUE(end != it);
  EXPECT_FALSE(end == it);

  // Active iterators from distinct listers compare unequal; end iterators equal.
  auto other_lister = op.GetLister("iter_dir/");
  auto other_it = other_lister.begin();
  EXPECT_FALSE(it == other_it);
  EXPECT_TRUE(it != other_it);
  EXPECT_TRUE(end == other_lister.end());
  EXPECT_FALSE(end != other_lister.end());

  std::unordered_set<std::string> paths;
  for (; it != end; ++it) {
    EXPECT_TRUE(it == it);
    EXPECT_FALSE(it != it);
    paths.insert((*it).path);
  }

  EXPECT_TRUE(it == end);
  EXPECT_FALSE(it != end);
  EXPECT_TRUE(it == it);
  EXPECT_FALSE(it != it);
  EXPECT_THAT(paths, ::testing::UnorderedElementsAre("iter_dir/", "iter_dir/a",
                                                     "iter_dir/b"));

  // Empty listing: begin() equals end() and is reflexive.
  auto empty_lister = op.GetLister("nonexistent_prefix/");
  auto empty_it = empty_lister.begin();
  auto empty_end = empty_lister.end();
  EXPECT_TRUE(empty_it == empty_it);
  EXPECT_FALSE(empty_it != empty_it);
  EXPECT_TRUE(empty_it == empty_end);
  EXPECT_FALSE(empty_it != empty_end);
}

} // namespace opendal::test
