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
#include <thread>
#include <utility>

#include "../framework/test_framework.hpp"

namespace opendal::test {

class DeleteBehaviorTest : public OpenDALTest {
protected:
    void SetUp() override {
        OpenDALTest::SetUp();
    }
};

// Test deleting existing file
OPENDAL_TEST_F(DeleteBehaviorTest, DeleteExistingFile) {
    OPENDAL_SKIP_IF_UNSUPPORTED_WRITE();
    OPENDAL_SKIP_IF_UNSUPPORTED_DELETE();
    auto path = random_path();
    auto content = random_string(100);
    
    // Create the file
    op_.Write(path, content);
    EXPECT_TRUE(op_.Exists(path));
    
    // Delete the file
    op_.Remove(path);
    EXPECT_FALSE(op_.Exists(path));
}

// Test deleting non-existent file (should not error)
OPENDAL_TEST_F(DeleteBehaviorTest, DeleteNonExistentFile) {
    OPENDAL_SKIP_IF_UNSUPPORTED_DELETE();
    auto path = random_path();
    
    // Ensure file doesn't exist
    EXPECT_FALSE(op_.Exists(path));
    
    // Delete non-existent file should not throw
    EXPECT_NO_THROW(op_.Remove(path));
}

// Test deleting empty directory
OPENDAL_TEST_F(DeleteBehaviorTest, DeleteEmptyDirectory) {
    OPENDAL_SKIP_IF_UNSUPPORTED_CREATE_DIR();
    OPENDAL_SKIP_IF_UNSUPPORTED_DELETE();
    auto dir_path = random_dir_path();
    
    // Create the directory
    op_.CreateDir(dir_path);
    EXPECT_TRUE(op_.Exists(dir_path));
    
    // Delete the directory
    op_.Remove(dir_path);
}

// Test deleting multiple files
OPENDAL_TEST_F(DeleteBehaviorTest, DeleteMultipleFiles) {
    OPENDAL_SKIP_IF_UNSUPPORTED_WRITE();
    OPENDAL_SKIP_IF_UNSUPPORTED_DELETE();
    std::vector<std::string> paths;
    
    // Create multiple files
    for (int i = 0; i < 10; ++i) {
        auto path = random_path();
        auto content = random_string(100);
        
        op_.Write(path, content);
        EXPECT_TRUE(op_.Exists(path));
        paths.push_back(path);
    }
    
    // Delete all files
    for (const auto& path : paths) {
        op_.Remove(path);
        EXPECT_FALSE(op_.Exists(path));
    }
}

// Test deleting files with special characters
OPENDAL_TEST_F(DeleteBehaviorTest, DeleteSpecialCharFile) {
    OPENDAL_SKIP_IF_UNSUPPORTED_WRITE();
    OPENDAL_SKIP_IF_UNSUPPORTED_DELETE();
    auto path = "test_with-special.chars_123/file-name_with.special.txt";
    auto content = random_string(100);
    
    op_.Write(path, content);
    EXPECT_TRUE(op_.Exists(path));

    // Delete the file
    op_.Remove(path);
    EXPECT_FALSE(op_.Exists(path));
}

// Test deleting large file
OPENDAL_TEST_F(DeleteBehaviorTest, DeleteLargeFile) {
    OPENDAL_SKIP_IF_UNSUPPORTED_WRITE();
    OPENDAL_SKIP_IF_UNSUPPORTED_DELETE();
    auto path = random_path();
    auto content = random_string(1024 * 1024); // 1MB
    
    // Create large file
    op_.Write(path, content);
    EXPECT_TRUE(op_.Exists(path));
    
    // Delete the file
    op_.Remove(path);
    EXPECT_FALSE(op_.Exists(path));
}

// Test concurrent deletes
OPENDAL_TEST_F(DeleteBehaviorTest, ConcurrentDeletes) {
    OPENDAL_SKIP_IF_UNSUPPORTED_WRITE();
    OPENDAL_SKIP_IF_UNSUPPORTED_DELETE();
    const int num_threads = 10;
    std::vector<std::thread> threads;
    std::vector<std::string> paths(num_threads);
    std::atomic<int> error_count{0};
    
    // Create files
    for (int i = 0; i < num_threads; ++i) {
        paths[i] = random_path();
        op_.Write(paths[i], random_string(100));
        EXPECT_TRUE(op_.Exists(paths[i]));
    }
    
    // Delete concurrently
    for (int i = 0; i < num_threads; ++i) {
        threads.emplace_back([&, i]() {
            try {
                op_.Remove(paths[i]);
            } catch (const std::exception& e) {
                error_count++;
            }
        });
    }
    
    for (auto& thread : threads) {
        thread.join();
    }
    
    EXPECT_EQ(error_count, 0);
    
    // Verify all files are deleted
    for (const auto& path : paths) {
        EXPECT_FALSE(op_.Exists(path));
    }
}

// Test delete after read
OPENDAL_TEST_F(DeleteBehaviorTest, DeleteAfterRead) {
    OPENDAL_SKIP_IF_UNSUPPORTED_WRITE();
    OPENDAL_SKIP_IF_UNSUPPORTED_DELETE();
    auto path = random_path();
    auto content = random_string(100);
    
    // Create and read file
    op_.Write(path, content);
    auto result = op_.Read(path);
    EXPECT_EQ(result, content);
    
    // Delete the file
    op_.Remove(path);
    EXPECT_FALSE(op_.Exists(path));
    
    // Try to read again (should fail)
    EXPECT_THROW({
        auto content2 = op_.Read(path);
    }, std::exception);
}

// Test delete and recreate
OPENDAL_TEST_F(DeleteBehaviorTest, DeleteAndRecreate) {
    OPENDAL_SKIP_IF_UNSUPPORTED_WRITE();
    OPENDAL_SKIP_IF_UNSUPPORTED_DELETE();
    auto path = random_path();
    auto original_content = random_string(100);
    auto new_content = random_string(200);
    
    // Create file
    op_.Write(path, original_content);
    EXPECT_TRUE(op_.Exists(path));
    auto result1 = op_.Read(path);
    EXPECT_EQ(result1, original_content);
    
    // Delete file
    op_.Remove(path);
    EXPECT_FALSE(op_.Exists(path));
    
    // Recreate with different content
    op_.Write(path, new_content);
    EXPECT_TRUE(op_.Exists(path));
    auto result2 = op_.Read(path);
    EXPECT_EQ(result2, new_content);
    EXPECT_NE(result2, original_content);
}

// Test deleting nested structure
OPENDAL_TEST_F(DeleteBehaviorTest, DeleteNestedStructure) {
    OPENDAL_SKIP_IF_UNSUPPORTED_WRITE();
    OPENDAL_SKIP_IF_UNSUPPORTED_CREATE_DIR();
    OPENDAL_SKIP_IF_UNSUPPORTED_DELETE();
    if (!capability_.stat) {
        GTEST_SKIP() << "Stat operations not supported";
    }

    auto base_dir = random_dir_path();
    auto level1_dir = base_dir + "level1/";
    auto level2_dir = level1_dir + "level2/";
    auto level3_dir = level2_dir + "level3/";
    auto deep_file = level3_dir + "deep_file.txt";
    
    // Create nested structure
    op_.CreateDir(base_dir);
    op_.CreateDir(level1_dir);
    op_.CreateDir(level2_dir);
    op_.CreateDir(level3_dir);
    op_.Write(deep_file, random_string(100));
    
    const std::vector<std::string> paths = {deep_file, level3_dir, level2_dir, level1_dir, base_dir};
    for (const auto& path : paths) {
        ASSERT_TRUE(op_.Exists(path)) << path;
    }

    // Remove children before their parents on services that require empty directories.
    for (const auto& path : paths) {
        op_.Remove(path);
    }

    for (const auto& path : paths) {
        EXPECT_FALSE(op_.Exists(path)) << path;
    }
}

// Test batch deletion via a concurrent deleter
OPENDAL_TEST_F(DeleteBehaviorTest, DeleterBatchDelete) {
    OPENDAL_SKIP_IF_UNSUPPORTED_WRITE();
    OPENDAL_SKIP_IF_UNSUPPORTED_DELETE();
    if (!capability_.stat) {
        GTEST_SKIP() << "Stat operations not supported";
    }

    std::vector<std::string> files;
    for (int i = 0; i < 6; ++i) {
        auto path = random_path();
        op_.Write(path, random_string(64));
        EXPECT_TRUE(op_.Exists(path));
        files.push_back(std::move(path));
    }

    opendal::DeleterOptions options;
    options.concurrent = 2;
    auto deleter = op_.GetDeleter(options);
    for (const auto& path : files) {
        deleter.Remove(path);
    }
    deleter.Close();

    for (const auto& path : files) {
        EXPECT_FALSE(op_.Exists(path));
    }
}

namespace {

class ScopedDeleteTestCleanup {
 public:
  explicit ScopedDeleteTestCleanup(const opendal::Operator& op) : op_(op) {}

  ~ScopedDeleteTestCleanup() noexcept {
    for (auto it = paths_.rbegin(); it != paths_.rend(); ++it) {
      try {
        CleanupPathVersions(op_, *it);
      } catch (const std::exception& err) {
        std::cerr << "Delete test cleanup failed for '" << *it
                  << "': " << err.what() << '\n';
      } catch (...) {
        std::cerr << "Delete test cleanup failed for '" << *it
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
                                   const opendal::Capability& capability) {
  if (capability.delete_with_if_version_match && meta.version.has_value()) {
    return true;
  }
  return capability.delete_with_if_match && meta.etag.has_value() &&
         meta.etag->rfind("W/\"", 0) != 0;
}

}  // namespace

OPENDAL_TEST_F(DeleteBehaviorTest, DeleteWithIfMatch) {
  if (!capability_.delete_with_if_match || !capability_.stat ||
      !supports_write() || !supports_delete()) {
    GTEST_SKIP() << "Delete with if_match not supported";
  }

  ScopedDeleteTestCleanup cleanup(op_);
  const auto path = random_path();
  const auto other = random_path();
  cleanup.TrackPath(path);
  cleanup.TrackPath(other);
  op_.Write(path, "payload");
  op_.Write(other, "other payload");
  const auto meta = op_.Stat(path);
  const auto other_meta = op_.Stat(other);
  ASSERT_TRUE(meta.etag.has_value());
  ASSERT_TRUE(other_meta.etag.has_value());
  ASSERT_NE(*meta.etag, *other_meta.etag);

  opendal::DeleteOptions options;
  options.if_match = other_meta.etag;
  EXPECT_THAT([&] { op_.Remove(path, options); },
              ::testing::ThrowsMessage<std::exception>(
                  ::testing::StartsWith("ConditionNotMatch")));
  EXPECT_TRUE(op_.Exists(path));
  const auto missing = random_path();
  cleanup.TrackPath(missing);
  EXPECT_THAT([&] { op_.Remove(missing, options); },
              ::testing::ThrowsMessage<std::exception>(
                  ::testing::StartsWith("ConditionNotMatch")));

  options.if_match = meta.etag;
  op_.Remove(path, options);
  EXPECT_FALSE(op_.Exists(path));

  {
    auto deleter = op_.GetDeleter();
    EXPECT_THAT(
        [&] {
          deleter.Remove(other, options);
          deleter.Close();
        },
        ::testing::ThrowsMessage<std::exception>(
            ::testing::StartsWith("ConditionNotMatch")));
  }
  EXPECT_TRUE(op_.Exists(other));

  auto deleter = op_.GetDeleter();
  options.if_match = other_meta.etag;
  deleter.Remove(other, options);
  deleter.Close();
  EXPECT_FALSE(op_.Exists(other));
}

OPENDAL_TEST_F(DeleteBehaviorTest, DeleteWithIfNoneMatch) {
  if (!capability_.delete_with_if_none_match || !capability_.stat ||
      !supports_write() || !supports_delete()) {
    GTEST_SKIP() << "Delete with if_none_match not supported";
  }

  ScopedDeleteTestCleanup cleanup(op_);
  const auto path = random_path();
  cleanup.TrackPath(path);
  op_.Write(path, "old");
  const auto stale = op_.Stat(path);
  op_.Write(path, "replacement");
  const auto fresh = op_.Stat(path);
  ASSERT_TRUE(stale.etag.has_value());
  ASSERT_TRUE(fresh.etag.has_value());
  ASSERT_NE(*stale.etag, *fresh.etag);

  opendal::DeleteOptions options;
  options.if_none_match = fresh.etag;
  EXPECT_THAT([&] { op_.Remove(path, options); },
              ::testing::ThrowsMessage<std::exception>(
                  ::testing::StartsWith("ConditionNotMatch")));
  EXPECT_TRUE(op_.Exists(path));
  const auto missing = random_path();
  cleanup.TrackPath(missing);
  EXPECT_NO_THROW(op_.Remove(missing, options));
  EXPECT_FALSE(op_.Exists(missing));

  options.if_none_match = stale.etag;
  op_.Remove(path, options);
  EXPECT_FALSE(op_.Exists(path));
}

OPENDAL_TEST_F(DeleteBehaviorTest, DeleteWithIfNotChanged) {
  if (!capability_.stat || !capability_.read || !supports_write() ||
      !supports_delete() ||
      (!capability_.delete_with_if_version_match &&
       !capability_.delete_with_if_match)) {
    GTEST_SKIP() << "Delete with if_not_changed not supported";
  }

  ScopedDeleteTestCleanup cleanup(op_);
  const auto path = random_path();
  cleanup.TrackPath(path);
  op_.Write(path, "old");
  const auto stale = op_.Stat(path);
  ASSERT_TRUE(HasUsableIfNotChangedIdentity(stale, capability_));
  op_.Write(path, "replacement");
  const auto fresh = op_.Stat(path);

  opendal::DeleteOptions options;
  options.if_not_changed = stale;
  EXPECT_THAT([&] { op_.Remove(path, options); },
              ::testing::ThrowsMessage<std::exception>(
                  ::testing::StartsWith("ConditionNotMatch")));
  EXPECT_EQ(op_.Read(path), "replacement");

  ASSERT_TRUE(HasUsableIfNotChangedIdentity(fresh, capability_));
  options.if_not_changed = fresh;
  op_.Remove(path, options);
  EXPECT_FALSE(op_.Exists(path));

  op_.Write(path, "recreated");
  const auto recreated = op_.Stat(path);
  ASSERT_TRUE(HasUsableIfNotChangedIdentity(recreated, capability_));
  options.if_not_changed = recreated;
  auto deleter = op_.GetDeleter();
  deleter.Remove(path, options);
  deleter.Close();
  EXPECT_FALSE(op_.Exists(path));
}

OPENDAL_TEST_F(DeleteBehaviorTest, DeleteWithIfVersionMatch) {
  if (!capability_.delete_with_if_version_match || !capability_.stat ||
      !supports_write() || !supports_delete()) {
    GTEST_SKIP() << "Delete with if_version_match not supported";
  }

  ScopedDeleteTestCleanup cleanup(op_);
  const auto path = random_path();
  cleanup.TrackPath(path);
  op_.Write(path, "v1");
  const auto first = op_.Stat(path);
  op_.Write(path, "v2");
  const auto second = op_.Stat(path);
  ASSERT_TRUE(first.version.has_value());
  ASSERT_TRUE(second.version.has_value());
  ASSERT_NE(*first.version, *second.version);

  opendal::DeleteOptions options;
  options.if_version_match = first.version;
  EXPECT_THAT([&] { op_.Remove(path, options); },
              ::testing::ThrowsMessage<std::exception>(
                  ::testing::StartsWith("ConditionNotMatch")));
  EXPECT_TRUE(op_.Exists(path));

  options.if_version_match = second.version;
  op_.Remove(path, options);
  EXPECT_FALSE(op_.Exists(path));
  EXPECT_THAT([&] { op_.Remove(path, options); },
              ::testing::ThrowsMessage<std::exception>(
                  ::testing::StartsWith("ConditionNotMatch")));
}

OPENDAL_TEST_F(DeleteBehaviorTest, DeleteWithIfVersionNotMatch) {
  if (!capability_.delete_with_if_version_not_match || !capability_.stat ||
      !supports_write() || !supports_delete()) {
    GTEST_SKIP() << "Delete with if_version_not_match not supported";
  }

  ScopedDeleteTestCleanup cleanup(op_);
  const auto path = random_path();
  cleanup.TrackPath(path);
  op_.Write(path, "v1");
  const auto first = op_.Stat(path);
  op_.Write(path, "v2");
  const auto second = op_.Stat(path);
  ASSERT_TRUE(first.version.has_value());
  ASSERT_TRUE(second.version.has_value());
  ASSERT_NE(*first.version, *second.version);

  opendal::DeleteOptions options;
  options.if_version_not_match = second.version;
  EXPECT_THAT([&] { op_.Remove(path, options); },
              ::testing::ThrowsMessage<std::exception>(
                  ::testing::StartsWith("ConditionNotMatch")));
  EXPECT_TRUE(op_.Exists(path));

  options.if_version_not_match = first.version;
  op_.Remove(path, options);
  EXPECT_FALSE(op_.Exists(path));
}

// Test restoring a deleted file, a live file, and a missing file.
OPENDAL_TEST_F(DeleteBehaviorTest, RestoreDeletedFile) {
  if (!capability_.restore || !capability_.read || !supports_write() ||
      !supports_delete() || !capability_.stat) {
    GTEST_SKIP() << "Restore operations not supported";
  }

  ScopedDeleteTestCleanup cleanup(op_);
  auto path = random_path();
  auto content = random_string(100);
  cleanup.TrackPath(path);

  op_.Write(path, content);
  op_.Remove(path);
  EXPECT_FALSE(op_.Exists(path));

  op_.Restore(path);
  EXPECT_EQ(op_.Read(path), content);

  // Restoring an already-live file succeeds.
  EXPECT_NO_THROW(op_.Restore(path));
  EXPECT_EQ(op_.Read(path), content);

  // Restoring an unknown path fails with NotFound.
  EXPECT_THAT([&] { op_.Restore(random_path()); },
              ::testing::ThrowsMessage<std::exception>(
                  ::testing::StartsWith("NotFound")));
}

// Test restoring a specific historical version.
OPENDAL_TEST_F(DeleteBehaviorTest, RestoreWithVersion) {
  if (!capability_.restore || !capability_.restore_with_version ||
      !capability_.read || !supports_write() || !supports_delete() ||
      !capability_.stat) {
    GTEST_SKIP() << "Versioned restore not supported";
  }

  ScopedDeleteTestCleanup cleanup(op_);
  auto path = random_path();
  auto old_content = random_string(100);
  auto new_content = random_string(120);
  cleanup.TrackPath(path);

  op_.Write(path, old_content);
  auto old_meta = op_.Stat(path);
  ASSERT_TRUE(old_meta.version.has_value());
  op_.Write(path, new_content);

  opendal::RestoreOptions options;
  options.version = *old_meta.version;
  op_.Restore(path, options);

  EXPECT_EQ(op_.Read(path), old_content);
}

// Test conditional restore with if_not_exists.
OPENDAL_TEST_F(DeleteBehaviorTest, RestoreWithIfNotExists) {
  if (!capability_.restore || !capability_.restore_with_version ||
      !capability_.restore_with_if_not_exists || !capability_.read ||
      !supports_write() || !supports_delete() || !capability_.stat ||
      !capability_.stat_with_version) {
    GTEST_SKIP() << "Conditional restore not supported";
  }

  ScopedDeleteTestCleanup cleanup(op_);

  auto deleted_path = random_path();
  auto deleted_content = random_string(100);
  cleanup.TrackPath(deleted_path);
  op_.Write(deleted_path, deleted_content);
  auto deleted_meta = op_.Stat(deleted_path);
  ASSERT_TRUE(deleted_meta.version.has_value());
  op_.Remove(deleted_path);

  opendal::RestoreOptions restore_deleted;
  restore_deleted.version = *deleted_meta.version;
  restore_deleted.if_not_exists = true;
  op_.Restore(deleted_path, restore_deleted);
  EXPECT_EQ(op_.Read(deleted_path), deleted_content);

  auto conflict_path = random_path();
  auto old_content = random_string(100);
  auto new_content = random_string(120);
  cleanup.TrackPath(conflict_path);
  op_.Write(conflict_path, old_content);
  auto conflict_meta = op_.Stat(conflict_path);
  ASSERT_TRUE(conflict_meta.version.has_value());
  op_.Write(conflict_path, new_content);

  opendal::RestoreOptions restore_conflict;
  restore_conflict.version = *conflict_meta.version;
  restore_conflict.if_not_exists = true;
  EXPECT_THAT([&] { op_.Restore(conflict_path, restore_conflict); },
              ::testing::ThrowsMessage<std::exception>(
                  ::testing::StartsWith("ConditionNotMatch")));
  EXPECT_EQ(op_.Read(conflict_path), new_content);
}

}  // namespace opendal::test
