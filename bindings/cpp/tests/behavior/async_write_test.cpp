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
using AsyncWriteBehaviorTest = AsyncOpenDALTest;

OPENDAL_TEST_F(AsyncWriteBehaviorTest, EmptyFile) {
  OPENDAL_SKIP_IF_UNSUPPORTED_WRITE();
  if (!capability_.write_can_empty || !capability_.read) GTEST_SKIP();

  auto path = random_path();
  sync_wait(async_op_->Write(path, {}));
  if (capability_.stat) {
    EXPECT_TRUE(sync_wait(async_op_->Exists(path)));
  }
  EXPECT_TRUE(sync_wait(async_op_->Read(path)).empty());
}

OPENDAL_TEST_F(AsyncWriteBehaviorTest, ConcurrentWrites) {
  OPENDAL_SKIP_IF_UNSUPPORTED_WRITE();
  if (!capability_.read) GTEST_SKIP();

  std::vector<std::string> paths;
  std::vector<std::vector<uint8_t>> contents;
  std::vector<async::Operator::WriteFuture> writes;
  for (size_t size : {100, 101, 102, 103, 104, 105, 106, 1024, 10240, 102400}) {
    if (capability_.write_total_max_size &&
        size > capability_.write_total_max_size)
      continue;
    paths.push_back(random_path());
    contents.push_back(random_bytes(size));
    writes.push_back(async_op_->Write(paths.back(), contents.back()));
  }
  if (writes.size() < 2)
    GTEST_SKIP() << "Write size limit too small for concurrent writes";
  sync_wait(cppcoro::when_all(std::move(writes)));

  for (size_t i = 0; i < paths.size(); ++i) {
    if (capability_.stat) {
      EXPECT_TRUE(sync_wait(async_op_->Exists(paths[i])));
    }
    EXPECT_THAT(sync_wait(async_op_->Read(paths[i])),
                testing::ElementsAreArray(contents[i]));
  }
}

OPENDAL_TEST_F(AsyncWriteBehaviorTest, OverwriteNestedFile) {
  OPENDAL_SKIP_IF_UNSUPPORTED_WRITE();
  if (!capability_.read) GTEST_SKIP();

  auto path = random_dir_path() + "deep/directory/file.txt";
  for (auto size : {100, 200}) {
    auto content = random_bytes(size);
    sync_wait(async_op_->Write(path, content));
    if (capability_.stat) {
      EXPECT_TRUE(sync_wait(async_op_->Exists(path)));
    }
    EXPECT_THAT(sync_wait(async_op_->Read(path)),
                testing::ElementsAreArray(content));
  }
}

}  // namespace opendal::test
