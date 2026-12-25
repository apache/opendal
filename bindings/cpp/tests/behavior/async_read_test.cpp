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

#include "../framework/test_framework.hpp"
#include "gmock/gmock.h"

namespace opendal::test {

using cppcoro::sync_wait;
using AsyncReadBehaviorTest = AsyncOpenDALTest;

OPENDAL_TEST_F(AsyncReadBehaviorTest, MissingFile) {
  if (!capability_.read) GTEST_SKIP();

  for (const auto& path :
       {random_path(), random_dir_path() + "deep/missing.txt"}) {
    try {
      sync_wait(async_op_->Read(path));
      FAIL() << "Expected NotFound for " << path;
    } catch (const rust::async::Error& e) {
      EXPECT_THAT(e.what(), testing::HasSubstr("NotFound"));
    }
  }
}

OPENDAL_TEST_F(AsyncReadBehaviorTest, InvalidPaths) {
  if (!capability_.read) GTEST_SKIP();

  EXPECT_THROW(sync_wait(async_op_->Read("")), rust::async::Error);
  auto path = random_path() + std::string("\0path", 5);
  EXPECT_THROW(sync_wait(async_op_->Read(path)), rust::async::Error);
}

OPENDAL_TEST_F(AsyncReadBehaviorTest, ConcurrentReads) {
  OPENDAL_SKIP_IF_UNSUPPORTED_WRITE();
  if (!capability_.read) GTEST_SKIP();

  std::vector<std::vector<uint8_t>> contents;
  std::vector<async::Operator::ReadFuture> reads;
  for (int i = 0; i < 10; ++i) {
    auto path = random_path();
    contents.push_back(random_bytes(100 + i * 10));
    sync_wait(async_op_->Write(path, contents.back()));
    reads.push_back(async_op_->Read(path));
  }

  auto results = sync_wait(cppcoro::when_all(std::move(reads)));
  ASSERT_EQ(results.size(), contents.size());
  for (size_t i = 0; i < results.size(); ++i) {
    EXPECT_THAT(results[i], testing::ElementsAreArray(contents[i]));
  }
}

OPENDAL_TEST_F(AsyncReadBehaviorTest, ReadFullFileAndChunks) {
  OPENDAL_SKIP_IF_UNSUPPORTED_WRITE();
  OPENDAL_SKIP_IF_UNSUPPORTED_CREATE_DIR();
  if (!capability_.read) GTEST_SKIP();

  auto dir = random_dir_path() + "test_with-special.chars_123/";
  auto path = dir + "file.txt";
  auto content = random_bytes(2003);
  sync_wait(async_op_->CreateDir(dir));
  sync_wait(async_op_->Write(path, content));
  EXPECT_THAT(sync_wait(async_op_->Read(path)),
              testing::ElementsAreArray(content));

  async::Reader reader(sync_wait(async_op_->GetReader(path)));
  EXPECT_THAT(sync_wait(reader.Read(0, content.size())),
              testing::ElementsAreArray(content));
  for (size_t offset = 0; offset < content.size(); offset += 100) {
    auto length = std::min<size_t>(100, content.size() - offset);
    auto chunk = sync_wait(reader.Read(offset, length));
    EXPECT_THAT(chunk,
                testing::ElementsAreArray(content.data() + offset, length));
  }
}

OPENDAL_TEST_F(AsyncReadBehaviorTest, RepeatedLargeReads) {
  OPENDAL_SKIP_IF_UNSUPPORTED_WRITE();
  if (!capability_.read) GTEST_SKIP();
  constexpr size_t size = 1024 * 1024;
  if (capability_.write_total_max_size &&
      capability_.write_total_max_size < size)
    GTEST_SKIP();

  auto path = random_path();
  auto content = random_bytes(size);
  sync_wait(async_op_->Write(path, content));
  if (capability_.stat) {
    EXPECT_TRUE(sync_wait(async_op_->Exists(path)));
  }
  for (int i = 0; i < 10; ++i) {
    auto result = sync_wait(async_op_->Read(path));
    EXPECT_TRUE(std::equal(result.begin(), result.end(), content.begin(),
                           content.end()));
  }
}

OPENDAL_TEST_F(AsyncReadBehaviorTest, ReadTimeout) {
  OPENDAL_SKIP_IF_UNSUPPORTED_WRITE();
  if (!capability_.read) GTEST_SKIP();

  auto path = random_path();
  auto content = random_bytes(1000);
  sync_wait(async_op_->Write(path, content));
  auto start = std::chrono::steady_clock::now();
  auto result = sync_wait(async_op_->Read(path));
  auto elapsed = std::chrono::steady_clock::now() - start;
  EXPECT_THAT(result, testing::ElementsAreArray(content));
  EXPECT_LT(elapsed, std::chrono::seconds(5));
}

}  // namespace opendal::test
