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

#pragma once

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "layer.hpp"
#include "lib.rs.h"
#include "opendal.hpp"
#include "utils/rust_converter.hpp"

namespace opendal {

struct TestOperatorAccess {
  static Operator FromRaw(ffi::Operator* pointer) noexcept {
    return Operator(pointer);
  }
  static const ffi::Operator* Raw(const Operator& op) noexcept {
    return op.operator_;
  }
};

}  // namespace opendal

namespace opendal::test {

enum class MockBackendKind {
  Hanging,
  Retryable,
};

class MockOperator {
 public:
  MockOperator(std::vector<std::unique_ptr<OperatorOption>> options,
                MockBackendKind kind)
      : layers_(ffi::layer_builder_new()) {
    FfiLayerBuilderMutator mutator(*layers_);
    for (const auto& option : options) {
      if (option != nullptr) {
        option->ApplyTo(mutator);
      }
    }

    if (kind == MockBackendKind::Hanging) {
      operator_ = ffi::new_test_hanging_operator(*layers_);
    } else {
      operator_ = ffi::new_test_retryable_operator(*layers_);
    }
  }

  MockOperator(const MockOperator&) = delete;
  MockOperator& operator=(const MockOperator&) = delete;

  ~MockOperator() {
    if (operator_ != nullptr) {
      ffi::delete_operator(operator_);
    }
  }

  std::string Read(std::string_view path) {
    const auto data = operator_->read(utils::rust_str(path));
    return {data.begin(), data.end()};
  }

  static uint64_t RetryAttemptCount() {
    return ffi::test_retryable_attempt_count();
  }

 private:
  rust::Box<ffi::LayerBuilder> layers_;
  ffi::Operator* operator_{nullptr};
};

class FlakyDeleterOperator {
 public:
  explicit FlakyDeleterOperator(uint64_t fail_delete_times = 0,
                                uint64_t fail_close_times = 0)
      : fixture_(ffi::new_test_flaky_deleter_fixture(fail_delete_times,
                                                     fail_close_times)),
        op_(TestOperatorAccess::FromRaw(fixture_->take_operator())) {}

  FlakyDeleterOperator(const FlakyDeleterOperator&) = delete;
  FlakyDeleterOperator& operator=(const FlakyDeleterOperator&) = delete;

  Operator& Op() noexcept { return op_; }
  uint64_t DeleteCount() const { return fixture_->delete_count(); }
  uint64_t CloseCount() const { return fixture_->close_count(); }
  uint64_t DropCount() const { return fixture_->drop_count(); }

 private:
  rust::Box<ffi::FlakyDeleterFixture> fixture_;
  Operator op_;
};

class MockRestoreOperator {
 public:
  explicit MockRestoreOperator(bool restore = true,
                               bool restore_with_version = true,
                               bool restore_with_if_not_exists = true)
      : fixture_(ffi::new_test_restore_fixture(restore, restore_with_version,
                                               restore_with_if_not_exists)),
        op_(TestOperatorAccess::FromRaw(fixture_->take_operator())) {}

  MockRestoreOperator(const MockRestoreOperator&) = delete;
  MockRestoreOperator& operator=(const MockRestoreOperator&) = delete;

  Operator& Op() noexcept { return op_; }
  void SetError(std::string_view kind, std::string_view message) {
    fixture_->set_error(utils::rust_str(kind), utils::rust_str(message));
  }
  void ClearError() { fixture_->clear_error(); }
  uint64_t CallCount() const { return fixture_->call_count(); }
  std::string LastPath() const { return std::string(fixture_->last_path()); }
  std::optional<std::string> LastVersion() const {
    if (!fixture_->last_has_version()) {
      return std::nullopt;
    }
    return std::string(fixture_->last_version());
  }
  bool LastIfNotExists() const { return fixture_->last_if_not_exists(); }

 private:
  rust::Box<ffi::MockRestoreFixture> fixture_;
  Operator op_;
};

inline Operator NewOperatorWithCapabilityOverrides(
    std::string_view scheme,
    const std::unordered_map<std::string, std::string>& config,
    std::vector<std::unique_ptr<OperatorOption>> options,
    std::string_view capability_overrides) {
  rust::Vec<ffi::HashMapValue> rust_map;
  rust_map.reserve(config.size());
  for (const auto& [k, v] : config) {
    rust_map.push_back({utils::rust_string(k), utils::rust_string(v)});
  }

  auto layers = ffi::layer_builder_new();
  FfiLayerBuilderMutator mutator(*layers);
  for (const auto& option : options) {
    if (option != nullptr) {
      option->ApplyTo(mutator);
    }
  }

  return TestOperatorAccess::FromRaw(
      ffi::new_test_operator_with_capability_overrides(
          utils::rust_str(scheme), std::move(rust_map), *layers,
          utils::rust_str(capability_overrides)));
}

inline void CleanupPathVersions(const Operator& op, std::string_view path) {
  const auto* raw = TestOperatorAccess::Raw(op);
  if (raw == nullptr) {
    return;
  }
  ffi::test_cleanup_path_versions(*raw, utils::rust_str(path));
}

}  // namespace opendal::test
