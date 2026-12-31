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
#include <exception>
#include <iostream>
#include <string>
#include <string_view>
#include <thread>

#include "../framework/test_framework.hpp"

namespace opendal::test {

class WriteBehaviorTest : public OpenDALTest {
 protected:
  void SetUp() override { OpenDALTest::SetUp(); }

  template <typename Write>
  void CheckContentLanguage(const std::string& data, const std::string& language,
                            Write write) {
    struct ScopedWritePath {
      const Operator& op;
      std::string path;

      ~ScopedWritePath() noexcept {
        try {
          CleanupPathVersions(op, path);
        } catch (const std::exception& err) {
          std::cerr << "Write test cleanup failed for '" << path
                    << "': " << err.what() << '\n';
        } catch (...) {
          std::cerr << "Write test cleanup failed for '" << path
                    << "': unknown exception\n";
        }
      }
    };

    SCOPED_TRACE(language);
    const ScopedWritePath target{op_, random_path()};
    WriteOptions options;
    options.content_language = language;
    write(target.path, data, options);

    const auto metadata = op_.Stat(target.path);
    EXPECT_TRUE(metadata.IsFile());
    EXPECT_EQ(metadata.ContentLength(), data.size());
    EXPECT_EQ(op_.Read(target.path), data);

    // Services may omit this best-effort header or return their own default.
    const auto& stored = metadata.ContentLanguage();
    if (stored && *stored != language) {
      const ScopedWritePath control{op_, random_path()};
      write(control.path, data, WriteOptions{});
      EXPECT_EQ(stored, op_.Stat(control.path).ContentLanguage());
    }
  }
};

// Test writing empty content
OPENDAL_TEST_F(WriteBehaviorTest, WriteEmptyContent) {
    OPENDAL_SKIP_IF_UNSUPPORTED_WRITE();
    // Check if the service supports writing empty content
    if (!op_.Info().write_can_empty) {
        GTEST_SKIP() << "Service doesn't support writing empty content";
    }
    auto path = random_path();
    std::string empty_content = "";
    
    op_.Write(path, empty_content);
    
    // Verify the file exists and is empty
    EXPECT_TRUE(op_.Exists(path));
    auto result = op_.Read(path);
    EXPECT_EQ(result, empty_content);
}

// Test writing small content
OPENDAL_TEST_F(WriteBehaviorTest, WriteSmallContent) {
    OPENDAL_SKIP_IF_UNSUPPORTED_WRITE();
    auto path = random_path();
    auto content = random_string(100);
    
    op_.Write(path, content);
    
    // Verify content
    EXPECT_TRUE(op_.Exists(path));
    auto result = op_.Read(path);
    EXPECT_EQ(result, content);
}

OPENDAL_TEST_F(WriteBehaviorTest, WriteWithChecksum) {
  OPENDAL_SKIP_IF_UNSUPPORTED_WRITE();
  if (!capability_.write_with_checksum || !capability_.read) {
    GTEST_SKIP() << "Requires write checksums and reads";
  }

  WriteOptions options;
  options.checksum = WriteChecksum::Any();
  const auto path = random_path();
  op_.Write(path, "original", options);
  ASSERT_EQ(op_.Read(path), "original");

  WriteOptions wrong_expected_options;
  // CRC32C("updated") is 0x38597a5d.
  wrong_expected_options.checksum =
      WriteChecksum::Expected("crc32c", {0x00, 0x00, 0x00, 0x00});
  EXPECT_THROW(op_.Write(path, "updated", wrong_expected_options),
               std::exception);
  EXPECT_EQ(op_.Read(path), "original");

  const auto writer_path = random_path();
  auto writer = op_.GetWriter(writer_path, options);
  writer.Write("buffered");
  writer.Close();
  EXPECT_EQ(op_.Read(writer_path), "buffered");

  // Only Any() is guaranteed. An unsupported algorithm must leave the file
  // intact.
  options.checksum = WriteChecksum::Algorithm("crc32c");
  std::string expected = "original";
  try {
    op_.Write(path, "replacement", options);
    expected = "replacement";
  } catch (const std::exception& err) {
    ASSERT_EQ(std::string_view(err.what()).find("Unsupported"), 0u)
        << err.what();
  }
  EXPECT_EQ(op_.Read(path), expected);
}

OPENDAL_TEST_F(WriteBehaviorTest, WriteWithContentLanguage) {
  OPENDAL_SKIP_IF_UNSUPPORTED_WRITE();
  OPENDAL_SKIP_IF_UNSUPPORTED_DELETE();
  if (!capability_.read || !capability_.stat) {
    GTEST_SKIP() << "Requires reads and stat";
  }

  CheckContentLanguage("bonjour", "fr-CA, en",
                       [&](std::string_view path, std::string_view data,
                           const WriteOptions& options) {
                         op_.Write(path, data, options);
                       });
}

OPENDAL_TEST_F(WriteBehaviorTest, WriteWithContentLanguageMultipart) {
  OPENDAL_SKIP_IF_UNSUPPORTED_WRITE();
  OPENDAL_SKIP_IF_UNSUPPORTED_DELETE();
  if (!capability_.write_can_multi || !capability_.read || !capability_.stat) {
    GTEST_SKIP() << "Requires multipart writes, reads and stat";
  }

  const auto minimum = capability_.write_multi_min_size;
  const std::size_t chunk = minimum == 0 ? 1024 : minimum;
  CheckContentLanguage(
      std::string(chunk, 'a') + "b", "es-MX",
      [&](std::string_view path, std::string_view data, WriteOptions options) {
        options.chunk = chunk;
        auto writer = op_.GetWriter(path, options);
        writer.Write(data.substr(0, chunk));
        writer.Write(data.substr(chunk));
        writer.Close();
      });
}

// Test writing large content
OPENDAL_TEST_F(WriteBehaviorTest, WriteLargeContent) {
    OPENDAL_SKIP_IF_UNSUPPORTED_WRITE();
    auto path = random_path();
    auto content = random_string(1024 * 1024); // 1MB
    
    op_.Write(path, content);
    
    // Verify content
    EXPECT_TRUE(op_.Exists(path));
    auto result = op_.Read(path);
    EXPECT_EQ(result, content);
}

// Test writing binary data
OPENDAL_TEST_F(WriteBehaviorTest, WriteBinaryData) {
    OPENDAL_SKIP_IF_UNSUPPORTED_WRITE();
    auto path = random_path();
    auto content = random_bytes(1000);
    
    // Convert to string for writing
    std::string content_str(content.begin(), content.end());
    op_.Write(path, content_str);
    
    // Verify content
    EXPECT_TRUE(op_.Exists(path));
    auto result = op_.Read(path);
    std::vector<uint8_t> result_bytes(result.begin(), result.end());
    EXPECT_EQ(result_bytes, content);
}

// Test overwriting existing file
OPENDAL_TEST_F(WriteBehaviorTest, OverwriteExistingFile) {
    OPENDAL_SKIP_IF_UNSUPPORTED_WRITE();
    auto path = random_path();
    auto original_content = random_string(100);
    auto new_content = random_string(200);
    
    // Write original content
    op_.Write(path, original_content);
    auto result1 = op_.Read(path);
    EXPECT_EQ(result1, original_content);
    
    op_.Write(path, new_content);
    auto result2 = op_.Read(path);
    EXPECT_EQ(result2, new_content);
    EXPECT_NE(result2, original_content);
}

// Test writing to nested path (should create intermediate directories)
OPENDAL_TEST_F(WriteBehaviorTest, WriteToNestedPath) {
    OPENDAL_SKIP_IF_UNSUPPORTED_WRITE();
    auto path = "nested/deep/directory/file.txt";
    auto content = random_string(100);
    
    op_.Write(path, content);
    
    // Verify content
    EXPECT_TRUE(op_.Exists(path));
    auto result = op_.Read(path);
    EXPECT_EQ(result, content);
}

// Test writing with special characters in filename
OPENDAL_TEST_F(WriteBehaviorTest, WriteSpecialCharFilename) {
    OPENDAL_SKIP_IF_UNSUPPORTED_WRITE();
    auto path = "test_with-special.chars_123/file-name_with.special.txt";
    auto content = random_string(100);
    
    op_.Write(path, content);
    
    // Verify content
    EXPECT_TRUE(op_.Exists(path));
    auto result = op_.Read(path);
    EXPECT_EQ(result, content);
}

// Test writing multiple files
OPENDAL_TEST_F(WriteBehaviorTest, WriteMultipleFiles) {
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
    
    // Verify all files
    for (size_t i = 0; i < paths.size(); ++i) {
        EXPECT_TRUE(op_.Exists(paths[i]));
        auto result = op_.Read(paths[i]);
        EXPECT_EQ(result, contents[i]);
    }
}

// Test writing with unicode content
OPENDAL_TEST_F(WriteBehaviorTest, WriteUnicodeContent) {
    OPENDAL_SKIP_IF_UNSUPPORTED_WRITE();
    auto path = random_path();
    std::string unicode_content = "Hello 世界 🌍 Здравствуй мир";
    
    op_.Write(path, unicode_content);
    
    // Verify content
    EXPECT_TRUE(op_.Exists(path));
    auto result = op_.Read(path);
    EXPECT_EQ(result, unicode_content);
}

// Test concurrent writes to different files
OPENDAL_TEST_F(WriteBehaviorTest, ConcurrentWritesDifferentFiles) {
    OPENDAL_SKIP_IF_UNSUPPORTED_WRITE();
    const int num_threads = 10;
    std::vector<std::thread> threads;
    std::vector<std::string> paths(num_threads);
    std::vector<std::string> contents(num_threads);
    std::atomic<int> error_count{0};
    
    for (int i = 0; i < num_threads; ++i) {
        paths[i] = random_path();
        contents[i] = random_string(100 + i);
    }
    
    for (int i = 0; i < num_threads; ++i) {
        threads.emplace_back([&, i]() {
            try {
                op_.Write(paths[i], contents[i]);
            } catch (const std::exception& e) {
                error_count++;
            }
        });
    }
    
    for (auto& thread : threads) {
        thread.join();
    }
    
    EXPECT_EQ(error_count, 0);
    
    // Verify all files were written correctly
    for (int i = 0; i < num_threads; ++i) {
        EXPECT_TRUE(op_.Exists(paths[i]));
        auto result = op_.Read(paths[i]);
        EXPECT_EQ(result, contents[i]);
    }
}

// Test writing with different content sizes
OPENDAL_TEST_F(WriteBehaviorTest, WriteDifferentSizes) {
    OPENDAL_SKIP_IF_UNSUPPORTED_WRITE();
    std::vector<size_t> sizes = {1, 10, 100, 1024, 10240, 102400};
    
    for (auto size : sizes) {
        auto path = random_path();
        auto content = random_string(size);
        
        op_.Write(path, content);
        
        // Verify content
        EXPECT_TRUE(op_.Exists(path));
        auto result = op_.Read(path);
        EXPECT_EQ(result.size(), size);
        EXPECT_EQ(result, content);
    }
}

// Test appending behavior (if supported)
OPENDAL_TEST_F(WriteBehaviorTest, WriteAppendBehavior) {
    OPENDAL_SKIP_IF_UNSUPPORTED_WRITE();
    auto path = random_path();
    auto content1 = random_string(100);
    auto content2 = random_string(100);
    
    // Write first content
    op_.Write(path, content1);
    auto result1 = op_.Read(path);
    EXPECT_EQ(result1, content1);
    
    op_.Write(path, content2);
    auto result2 = op_.Read(path);
    EXPECT_EQ(result2, content2);
    EXPECT_NE(result2, content1 + content2); // Should not be appended
}

} // namespace opendal::test 