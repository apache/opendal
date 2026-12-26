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

#include <algorithm>
#include <set>
#include <thread>

#include "../framework/test_framework.hpp"
#include "gmock/gmock.h"

namespace opendal::test {

using cppcoro::sync_wait;
class AsyncListBehaviorTest : public AsyncOpenDALTest {
 protected:
  // COS ListObjects can lag behind PUT (apache/opendal#7502). Wait for
  // visibility before testing each listing API, including concurrent calls.
  void WaitForCosVisibility(const std::string& dir,
                            const std::vector<std::string>& expected) {
    if (TestConfig::instance().service_name() != "cos") return;

    using namespace std::chrono_literals;
    auto deadline = std::chrono::steady_clock::now() + 5s;
    for (;;) {
      std::set<std::string> missing(expected.begin(), expected.end());
      for (const auto& entry : sync_wait(async_op_->List(dir))) {
        auto path = std::string(entry);
        ASSERT_EQ(missing.erase(path), 1)
            << "Unexpected or duplicate: " << path;
      }
      if (missing.empty()) return;
      ASSERT_LT(std::chrono::steady_clock::now(), deadline)
          << "Missing entries: " << testing::PrintToString(missing);
      std::this_thread::sleep_for(250ms);
    }
  }
};

OPENDAL_TEST_F(AsyncListBehaviorTest, EmptyDirectory) {
  OPENDAL_SKIP_IF_UNSUPPORTED_LIST();
  OPENDAL_SKIP_IF_UNSUPPORTED_CREATE_DIR();

  auto dir = random_dir_path();
  sync_wait(async_op_->CreateDir(dir));
  ASSERT_NO_FATAL_FAILURE(WaitForCosVisibility(dir, {dir}));
  auto entries = sync_wait(async_op_->List(dir));
  ASSERT_EQ(entries.size(), 1);
  EXPECT_EQ(std::string(entries[0]), dir);
}

OPENDAL_TEST_F(AsyncListBehaviorTest, ListAndIterateDirectory) {
  OPENDAL_SKIP_IF_UNSUPPORTED_LIST();
  OPENDAL_SKIP_IF_UNSUPPORTED_CREATE_DIR();
  OPENDAL_SKIP_IF_UNSUPPORTED_WRITE();

  auto dir = random_dir_path();
  sync_wait(async_op_->CreateDir(dir));
  std::vector<std::string> expected{dir};
  for (int i = 1; i <= 3; ++i) {
    expected.push_back(dir + "file" + std::to_string(i) + ".txt");
    auto content = random_bytes(100 * i);
    sync_wait(async_op_->Write(expected.back(), content));
  }

  ASSERT_NO_FATAL_FAILURE(WaitForCosVisibility(dir, expected));
  auto entries = sync_wait(async_op_->List(dir));
  std::vector<std::string> listed(entries.begin(), entries.end());
  EXPECT_THAT(listed, testing::UnorderedElementsAreArray(expected));

  async::Lister lister(sync_wait(async_op_->GetLister(dir)));
  std::vector<std::string> paths;
  for (;;) {
    auto entry = sync_wait(lister.Next());
    if (entry.empty()) break;
    paths.emplace_back(entry);
    ASSERT_LE(paths.size(), expected.size());
  }
  EXPECT_THAT(paths, testing::UnorderedElementsAreArray(expected));
}

OPENDAL_TEST_F(AsyncListBehaviorTest, ConcurrentLists) {
  OPENDAL_SKIP_IF_UNSUPPORTED_LIST();
  OPENDAL_SKIP_IF_UNSUPPORTED_CREATE_DIR();
  OPENDAL_SKIP_IF_UNSUPPORTED_WRITE();

  auto dir = random_dir_path();
  sync_wait(async_op_->CreateDir(dir));
  std::vector<std::string> expected{dir};
  auto content = random_bytes(50);
  // vsftpd limits connections per client. Keep all 100 writes concurrent
  // elsewhere to exercise connection pool wakeups (apache/opendal#10268).
  constexpr int file_count = 100;
  const int batch_size =
      TestConfig::instance().service_name() == "ftp" ? 10 : file_count;
  for (int start = 0; start < file_count; start += batch_size) {
    std::vector<async::Operator::WriteFuture> writes;
    for (int i = start; i < std::min(start + batch_size, file_count); ++i) {
      expected.push_back(dir + "file_" + std::to_string(i) + ".txt");
      writes.push_back(async_op_->Write(expected.back(), content));
    }
    sync_wait(cppcoro::when_all(std::move(writes)));
  }

  ASSERT_NO_FATAL_FAILURE(WaitForCosVisibility(dir, expected));
  std::vector<async::Operator::ListFuture> lists;
  for (int i = 0; i < 5; ++i) {
    lists.push_back(async_op_->List(dir));
  }
  auto results = sync_wait(cppcoro::when_all(std::move(lists)));
  ASSERT_EQ(results.size(), 5);
  for (const auto& entries : results) {
    std::vector<std::string> listed(entries.begin(), entries.end());
    EXPECT_THAT(listed, testing::UnorderedElementsAreArray(expected));
  }
}

}  // namespace opendal::test
