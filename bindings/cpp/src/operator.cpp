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

#include <cstdint>
#include <stdexcept>

#include "lib.rs.h"
#include "opendal.hpp"
#include "utils/capability_converter.hpp"
#include "utils/ffi_converter.hpp"
#include "utils/metadata_converter.hpp"
#include "utils/options_converter.hpp"
#include "utils/rust_converter.hpp"

namespace opendal {

namespace {

const ffi::Operator &CheckedOperator(const ffi::Operator *op) {
  if (op == nullptr) {
    throw std::logic_error(
        "opendal::Operator method called on an uninitialized or moved-from "
        "object");
  }
  return *op;
}

}  // namespace

Operator::Operator() noexcept = default;

Operator::Operator(ffi::Operator *pointer) noexcept : operator_{pointer} {}

void Operator::Destroy() noexcept {
  if (operator_) {
    ffi::delete_operator(operator_);
    operator_ = nullptr;
  }
}

Operator::Operator(std::string_view scheme,
                   const std::unordered_map<std::string, std::string> &config,
                   std::vector<std::unique_ptr<OperatorOption>> options) {
  auto rust_map = rust::Vec<ffi::HashMapValue>();
  rust_map.reserve(config.size());

  for (auto &[k, v] : config) {
    rust_map.push_back({utils::rust_string(k), utils::rust_string(v)});
  }

  auto layers = ffi::layer_builder_new();
  FfiLayerBuilderMutator mutator(*layers);
  for (const auto &option : options) {
    if (option != nullptr) {
      option->ApplyTo(mutator);
    }
  }

  operator_ = ffi::new_operator(utils::rust_str(scheme), rust_map, *layers);
}

Operator::~Operator() noexcept { Destroy(); }

Operator::Operator(Operator &&other) noexcept : operator_(other.operator_) {
  other.operator_ = nullptr;
}

Operator &Operator::operator=(Operator &&other) noexcept {
  if (this != &other) {
    Destroy();

    operator_ = other.operator_;
    other.operator_ = nullptr;
  }

  return *this;
}

bool Operator::Available() const { return operator_ != nullptr; }

std::string Operator::Read(std::string_view path) {
  auto rust_vec = CheckedOperator(operator_).read(utils::rust_str(path));
  return {rust_vec.begin(), rust_vec.end()};
}

std::string Operator::Read(std::string_view path, const ReadOptions &options) {
  auto rust_vec = CheckedOperator(operator_).read_options(
      utils::rust_str(path), utils::ToFfiOptions(options));
  return {rust_vec.begin(), rust_vec.end()};
}

void Operator::Write(std::string_view path, std::string_view data) {
  CheckedOperator(operator_).write(utils::rust_str(path),
                                   utils::rust_slice<const uint8_t>(data));
}

void Operator::Write(std::string_view path, std::string_view data,
                     const WriteOptions &options) {
  CheckedOperator(operator_).write_options(
      utils::rust_str(path), utils::rust_slice<const uint8_t>(data),
      utils::ToFfiOptions(options));
}

bool Operator::Exists(std::string_view path) {
  return CheckedOperator(operator_).exists(utils::rust_str(path));
}

bool Operator::IsExist(std::string_view path) { return Exists(path); }

void Operator::CreateDir(std::string_view path) {
  CheckedOperator(operator_).create_dir(utils::rust_str(path));
}

void Operator::Copy(std::string_view src, std::string_view dst) {
  CheckedOperator(operator_).copy(utils::rust_str(src), utils::rust_str(dst));
}

void Operator::Copy(std::string_view src, std::string_view dst,
                    const CopyOptions &options) {
  CheckedOperator(operator_).copy_options(
      utils::rust_str(src), utils::rust_str(dst), utils::ToFfiOptions(options));
}

Metadata Operator::Compose(const std::vector<std::string> &sources,
                           std::string_view target) {
  const auto &op = CheckedOperator(operator_);
  rust::Vec<rust::String> rust_sources;
  rust_sources.reserve(sources.size());
  for (const auto &source : sources) {
    rust_sources.push_back(utils::rust_string(source));
  }
  return utils::parse_metadata(
      op.compose(std::move(rust_sources), utils::rust_str(target)));
}

Metadata Operator::Compose(const std::vector<std::string> &sources,
                           std::string_view target,
                           const ComposeOptions &options) {
  const auto &op = CheckedOperator(operator_);
  rust::Vec<rust::String> rust_sources;
  rust_sources.reserve(sources.size());
  for (const auto &source : sources) {
    rust_sources.push_back(utils::rust_string(source));
  }
  return utils::parse_metadata(
      op.compose_options(std::move(rust_sources), utils::rust_str(target),
                         utils::ToFfiOptions(options)));
}

Metadata Operator::ComposeSources(const std::vector<ComposeSource> &sources,
                                  std::string_view target) {
  const auto &op = CheckedOperator(operator_);
  rust::Vec<ffi::ComposeSource> rust_sources;
  rust_sources.reserve(sources.size());
  for (const auto &source : sources) {
    rust_sources.push_back(ffi::ComposeSource{
        utils::rust_string(source.path),
        utils::ToFfiOptions(source.options),
    });
  }
  return utils::parse_metadata(
      op.compose_sources(std::move(rust_sources), utils::rust_str(target)));
}

Metadata Operator::ComposeSources(const std::vector<ComposeSource> &sources,
                                  std::string_view target,
                                  const ComposeOptions &options) {
  const auto &op = CheckedOperator(operator_);
  rust::Vec<ffi::ComposeSource> rust_sources;
  rust_sources.reserve(sources.size());
  for (const auto &source : sources) {
    rust_sources.push_back(ffi::ComposeSource{
        utils::rust_string(source.path),
        utils::ToFfiOptions(source.options),
    });
  }
  return utils::parse_metadata(op.compose_sources_options(
      std::move(rust_sources), utils::rust_str(target),
      utils::ToFfiOptions(options)));
}

void Operator::Rename(std::string_view src, std::string_view dst) {
  CheckedOperator(operator_).rename(utils::rust_str(src), utils::rust_str(dst));
}

void Operator::Rename(std::string_view src, std::string_view dst,
                      const RenameOptions &options) {
  CheckedOperator(operator_).rename_options(
      utils::rust_str(src), utils::rust_str(dst), utils::ToFfiOptions(options));
}

void Operator::Restore(std::string_view path) {
  CheckedOperator(operator_).restore(utils::rust_str(path));
}

void Operator::Restore(std::string_view path, const RestoreOptions &options) {
  CheckedOperator(operator_).restore_options(utils::rust_str(path),
                                             utils::ToFfiOptions(options));
}

void Operator::Remove(std::string_view path) {
  CheckedOperator(operator_).remove(utils::rust_str(path));
}

void Operator::Remove(std::string_view path, const DeleteOptions &options) {
  CheckedOperator(operator_).remove_options(utils::rust_str(path),
                                            utils::ToFfiOptions(options));
}

void Operator::RemoveAll(const std::vector<std::string> &paths) {
  const auto &op = CheckedOperator(operator_);
  rust::Vec<rust::String> rust_paths;
  rust_paths.reserve(paths.size());
  for (const auto &path : paths) {
    rust_paths.push_back(utils::rust_string(path));
  }
  op.remove_all(std::move(rust_paths));
}

Deleter Operator::GetDeleter() { return CheckedOperator(operator_).deleter(); }

Deleter Operator::GetDeleter(const DeleterOptions &options) {
  return CheckedOperator(operator_).deleter_options(
      utils::ToFfiOptions(options));
}

Metadata Operator::Stat(std::string_view path) {
  return utils::parse_metadata(
      CheckedOperator(operator_).stat(utils::rust_str(path)));
}

Metadata Operator::Stat(std::string_view path, const StatOptions &options) {
  return utils::parse_metadata(CheckedOperator(operator_).stat_options(
      utils::rust_str(path), utils::ToFfiOptions(options)));
}

std::vector<Entry> Operator::List(std::string_view path) {
  auto rust_vec = CheckedOperator(operator_).list(utils::rust_str(path));

  std::vector<Entry> entries;
  entries.reserve(rust_vec.size());
  for (auto &&entry : rust_vec) {
    entries.emplace_back(utils::parse_entry(std::move(entry)));
  }

  return entries;
}

std::vector<Entry> Operator::List(std::string_view path,
                                  const ListOptions &options) {
  auto rust_vec = CheckedOperator(operator_).list_options(
      utils::rust_str(path), utils::ToFfiOptions(options));

  std::vector<Entry> entries;
  entries.reserve(rust_vec.size());
  for (auto &&entry : rust_vec) {
    entries.emplace_back(utils::parse_entry(std::move(entry)));
  }

  return entries;
}

Lister Operator::GetLister(std::string_view path) {
  return CheckedOperator(operator_).lister(utils::rust_str(path));
}

Lister Operator::GetLister(std::string_view path, const ListOptions &options) {
  return CheckedOperator(operator_).lister_options(
      utils::rust_str(path), utils::ToFfiOptions(options));
}

Reader Operator::GetReader(std::string_view path) {
  return CheckedOperator(operator_).reader(utils::rust_str(path));
}

Reader Operator::GetReader(std::string_view path,
                           const ReaderOptions &options) {
  return CheckedOperator(operator_).reader_options(
      utils::rust_str(path), utils::ToFfiOptions(options));
}

Writer Operator::GetWriter(std::string_view path) {
  return CheckedOperator(operator_).writer(utils::rust_str(path));
}

Writer Operator::GetWriter(std::string_view path, const WriteOptions &options) {
  return CheckedOperator(operator_).writer_options(
      utils::rust_str(path), utils::ToFfiOptions(options));
}

Capability Operator::Info() {
  return utils::parse_capability(CheckedOperator(operator_).info());
}

Hints Operator::GetHints() const {
  return utils::parse_hints(CheckedOperator(operator_).hints());
}

}  // namespace opendal
