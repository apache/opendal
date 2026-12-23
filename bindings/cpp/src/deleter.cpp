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

#include <stdexcept>

#include "lib.rs.h"
#include "opendal.hpp"
#include "utils/options_converter.hpp"
#include "utils/rust_converter.hpp"

namespace opendal {

namespace {

ffi::Deleter &CheckedDeleter(ffi::Deleter *deleter) {
  if (deleter == nullptr) {
    throw std::logic_error(
        "opendal::Deleter method called on a moved-from object");
  }
  return *deleter;
}

}  // namespace

void Deleter::Destroy() noexcept {
  if (deleter_) {
    ffi::delete_deleter(deleter_);
    deleter_ = nullptr;
  }
}

Deleter::Deleter(ffi::Deleter *deleter) noexcept : deleter_{deleter} {}

Deleter::Deleter(Deleter &&other) noexcept : deleter_{other.deleter_} {
  other.deleter_ = nullptr;
}

Deleter::~Deleter() noexcept { Destroy(); }

void Deleter::Remove(std::string_view path) {
  CheckedDeleter(deleter_).remove(utils::rust_str(path));
}

void Deleter::Remove(std::string_view path, const DeleteOptions &options) {
  CheckedDeleter(deleter_).remove_options(utils::rust_str(path),
                                          utils::ToFfiOptions(options));
}

void Deleter::Close() { CheckedDeleter(deleter_).close(); }

}  // namespace opendal
