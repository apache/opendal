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

#include <atomic>
#include <iostream>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "../framework/test_framework.hpp"

namespace opendal::test {

namespace {

class ScopedReadTestCleanup {
 public:
  explicit ScopedReadTestCleanup(const opendal::Operator& op) : op_(op) {}

  ~ScopedReadTestCleanup() noexcept {
    for (auto it = paths_.rbegin(); it != paths_.rend(); ++it) {
      try {
        CleanupPathVersions(op_, *it);
      } catch (const std::exception& err) {
        std::cerr << "Read test cleanup failed for '" << *it
                  << "': " << err.what() << '\n';
      } catch (...) {
        std::cerr << "Read test cleanup failed for '" << *it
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

class ReadBehaviorTest : public OpenDALTest {
protected:
    void SetUp() override {
        OpenDALTest::SetUp();
    }
};

// Test reading non-existent file
OPENDAL_TEST_F(ReadBehaviorTest, ReadNonExistentFile) {
    // This test only requires read capability and expects failure - can run on read-only services
    auto path = random_path();
    
    EXPECT_THROW({
        auto content = op_.Read(path);
    }, std::exception);
}

// Test reading empty file
OPENDAL_TEST_F(ReadBehaviorTest, ReadEmptyFile) {
    OPENDAL_SKIP_IF_UNSUPPORTED_WRITE();
    if (!op_.Info().write_can_empty) {
        GTEST_SKIP() << "Service doesn't support writing empty content";
    }
    auto path = random_path();
    std::string empty_content = "";
    
    // Write empty file
    op_.Write(path, empty_content);
    
    // Read it back
    auto result = op_.Read(path);
    EXPECT_EQ(result, empty_content);
}

// Test reading small file
OPENDAL_TEST_F(ReadBehaviorTest, ReadSmallFile) {
    OPENDAL_SKIP_IF_UNSUPPORTED_WRITE();
    auto path = random_path();
    auto content = random_string(100);
    
    // Write the file
    op_.Write(path, content);
    
    // Read it back
    auto result = op_.Read(path);
    EXPECT_EQ(result, content);
}

OPENDAL_TEST_F(ReadBehaviorTest, ReadWithLimit) {
  if (!capability_.read || !supports_write()) {
    GTEST_SKIP() << "Requires read and write";
  }

  ScopedReadTestCleanup cleanup(op_);
  const auto path = random_path();
  cleanup.TrackPath(path);
  op_.Write(path, "abcdef");
  ReadOptions options;
  options.range = ReadRange::Range(1, 5);
  options.limit = 2;
  EXPECT_EQ(op_.Read(path, options), "bc");
  options.range = ReadRange::Offset(5);
  EXPECT_EQ(op_.Read(path, options), "f");
  options.limit = 0;
  EXPECT_TRUE(op_.Read(random_path(), options).empty());
}

OPENDAL_TEST_F(ReadBehaviorTest, ReadWithIfVersionMatch) {
  if (!capability_.read || !capability_.read_with_if_version_match ||
      !capability_.stat || !supports_write()) {
    GTEST_SKIP() << "Requires read with if_version_match, stat and write";
  }

  ScopedReadTestCleanup cleanup(op_);
  const auto path = random_path();
  cleanup.TrackPath(path);
  op_.Write(path, "first");
  ReadOptions options;
  options.if_version_match = op_.Stat(path).version;
  ASSERT_TRUE(options.if_version_match.has_value());
  EXPECT_EQ(op_.Read(path, options), "first");

  op_.Write(path, "second");
  EXPECT_THAT([&] { op_.Read(path, options); },
              ::testing::ThrowsMessage<std::exception>(
                  ::testing::StartsWith("ConditionNotMatch")));
  EXPECT_THAT([&] { op_.Read(random_path(), options); },
              ::testing::ThrowsMessage<std::exception>(
                  ::testing::StartsWith("NotFound")));
}

OPENDAL_TEST_F(ReadBehaviorTest, ReadWithIfVersionNotMatch) {
  if (!capability_.read || !capability_.read_with_if_version_not_match ||
      !capability_.stat || !supports_write()) {
    GTEST_SKIP() << "Requires read with if_version_not_match, stat and write";
  }

  ScopedReadTestCleanup cleanup(op_);
  const auto path = random_path();
  cleanup.TrackPath(path);
  op_.Write(path, "first");
  ReadOptions options;
  options.if_version_not_match = op_.Stat(path).version;
  ASSERT_TRUE(options.if_version_not_match.has_value());
  EXPECT_THAT([&] { op_.Read(path, options); },
              ::testing::ThrowsMessage<std::exception>(
                  ::testing::StartsWith("ConditionNotMatch")));

  op_.Write(path, "second");
  EXPECT_EQ(op_.Read(path, options), "second");
  EXPECT_THAT([&] { op_.Read(random_path(), options); },
              ::testing::ThrowsMessage<std::exception>(
                  ::testing::StartsWith("NotFound")));
}

OPENDAL_TEST_F(ReadBehaviorTest, ReaderWithIfVersionMatch) {
  if (!capability_.read || !capability_.read_with_if_version_match ||
      !capability_.stat || !capability_.stat_with_if_version_match ||
      !supports_write()) {
    GTEST_SKIP() << "Requires read and stat with if_version_match and write";
  }

  ScopedReadTestCleanup cleanup(op_);
  const auto path = random_path();
  cleanup.TrackPath(path);
  op_.Write(path, "first");
  ReaderOptions options;
  options.if_version_match = op_.Stat(path).version;
  ASSERT_TRUE(options.if_version_match.has_value());
  auto reader = op_.GetReader(path, options);

  // The object can change between the initial stat and the first range read.
  op_.Write(path, "other");
  char buf[5];
  EXPECT_THAT([&] { reader.ReadAt(buf, sizeof(buf), 0); },
              ::testing::ThrowsMessage<std::exception>(
                  ::testing::StartsWith("ConditionNotMatch")));
  EXPECT_THAT([&] { op_.GetReader(path, options); },
              ::testing::ThrowsMessage<std::exception>(
                  ::testing::StartsWith("ConditionNotMatch")));
}

OPENDAL_TEST_F(ReadBehaviorTest, ReaderWithIfVersionNotMatch) {
  if (!capability_.read || !capability_.read_with_if_version_not_match ||
      !capability_.stat || !capability_.stat_with_if_version_not_match ||
      !supports_write()) {
    GTEST_SKIP()
        << "Requires read and stat with if_version_not_match and write";
  }

  ScopedReadTestCleanup cleanup(op_);
  const auto path = random_path();
  cleanup.TrackPath(path);
  op_.Write(path, "first");
  ReaderOptions options;
  options.if_version_not_match = op_.Stat(path).version;
  ASSERT_TRUE(options.if_version_not_match.has_value());
  EXPECT_THAT([&] { op_.GetReader(path, options); },
              ::testing::ThrowsMessage<std::exception>(
                  ::testing::StartsWith("ConditionNotMatch")));

  options.content_length_hint = 5;
  auto reader = op_.GetReader(path, options);
  char buf[5];
  EXPECT_THAT([&] { reader.Read(buf, sizeof(buf)); },
              ::testing::ThrowsMessage<std::exception>(
                  ::testing::StartsWith("ConditionNotMatch")));

  op_.Write(path, "other");
  auto updated = op_.GetReader(path, options);
  ASSERT_EQ(updated.Read(buf, sizeof(buf)), 5);
  EXPECT_EQ(std::string(buf, sizeof(buf)), "other");
}

// Test reading large file
OPENDAL_TEST_F(ReadBehaviorTest, ReadLargeFile) {
    OPENDAL_SKIP_IF_UNSUPPORTED_WRITE();
    auto path = random_path();
    auto content = random_string(1024 * 1024); // 1MB
    
    // Write the file
    op_.Write(path, content);
    
    // Read it back
    auto result = op_.Read(path);
    EXPECT_EQ(result, content);
}

// Test reading binary data
OPENDAL_TEST_F(ReadBehaviorTest, ReadBinaryData) {
    OPENDAL_SKIP_IF_UNSUPPORTED_WRITE();
    auto path = random_path();
    auto content = random_bytes(1000);
    
    // Write binary data
    std::string content_str(content.begin(), content.end());
    op_.Write(path, content_str);
    
    // Read it back
    auto result = op_.Read(path);
    std::vector<uint8_t> result_bytes(result.begin(), result.end());
    EXPECT_EQ(result_bytes, content);
}

// Test reading with special characters in path
OPENDAL_TEST_F(ReadBehaviorTest, ReadSpecialCharPath) {
    OPENDAL_SKIP_IF_UNSUPPORTED_WRITE();
    OPENDAL_SKIP_IF_UNSUPPORTED_CREATE_DIR();
    auto path = "test_with-special.chars_123/file.txt";
    auto content = random_string(100);
    
    // Create directory first
    op_.CreateDir("test_with-special.chars_123/");
    
    // Write the file
    op_.Write(path, content);
    
    // Read it back
    auto result = op_.Read(path);
    EXPECT_EQ(result, content);
}

// Test reading multiple files
OPENDAL_TEST_F(ReadBehaviorTest, ReadMultipleFiles) {
    OPENDAL_SKIP_IF_UNSUPPORTED_WRITE();
    std::vector<std::string> paths;
    std::vector<std::string> contents;
    
    for (int i = 0; i < 10; ++i) {
        auto path = random_path();
        auto content = random_string(100 + i * 10);
        
        paths.push_back(path);
        contents.push_back(content);
        
        op_.Write(path, content);
    }
    
    // Read all files back
    for (size_t i = 0; i < paths.size(); ++i) {
        auto result = op_.Read(paths[i]);
        EXPECT_EQ(result, contents[i]);
    }
}

// Test reading after modification
OPENDAL_TEST_F(ReadBehaviorTest, ReadAfterModification) {
    OPENDAL_SKIP_IF_UNSUPPORTED_WRITE();
    auto path = random_path();
    auto original_content = random_string(100);
    auto modified_content = random_string(150);
    
    // Write original content
    op_.Write(path, original_content);
    
    // Verify original content
    auto result1 = op_.Read(path);
    EXPECT_EQ(result1, original_content);
    
    op_.Write(path, modified_content);

    // Verify modified content
    auto result2 = op_.Read(path);
    EXPECT_EQ(result2, modified_content);
}

// Test concurrent reads (if threading is available)
OPENDAL_TEST_F(ReadBehaviorTest, ConcurrentReads) {
    OPENDAL_SKIP_IF_UNSUPPORTED_WRITE();
    auto path = random_path();
    auto content = random_string(1000);
    
    // Write the file
    op_.Write(path, content);
    
    const int num_threads = 10;
    std::vector<std::thread> threads;
    std::vector<std::string> results(num_threads);
    std::atomic<int> error_count{0};
    
    for (int i = 0; i < num_threads; ++i) {
        threads.emplace_back([&, i]() {
            try {
                results[i] = op_.Read(path);
            } catch (const std::exception& e) {
                error_count++;
            }
        });
    }
    
    for (auto& thread : threads) {
        thread.join();
    }
    
    EXPECT_EQ(error_count, 0);
    for (const auto& result : results) {
        EXPECT_EQ(result, content);
    }
}

} // namespace opendal::test 