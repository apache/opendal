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

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <exception>
#include <iostream>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "data_structure.hpp"
#include "layer.hpp"

namespace opendal {

namespace ffi {
class Operator;
class Reader;
class Lister;
class Writer;
class Deleter;
}  // namespace ffi

class Reader;
class Lister;
class Writer;
class Deleter;

/**
 * @class Operator
 * @brief Operator is the entry for all public APIs.
 */
class Operator {
 public:
  Operator() noexcept;

  /**
   * @brief Construct a new Operator object
   *
   * @param scheme The scheme of the operator, same as the name of rust doc
   * @param config The configuration of the operator, same as the service doc
   * @param options Optional layers to apply during construction
   */
  Operator(std::string_view scheme,
           const std::unordered_map<std::string, std::string> &config = {},
           std::vector<std::unique_ptr<OperatorOption>> options = {});

  /**
   * @brief Create an operator from a trusted storage URI and trusted config.
   * Config overrides matching query keys. Other query settings still apply.
   * Pass options to apply explicit layers as in the constructor.
   */
  static Operator FromUri(
      std::string_view uri,
      const std::unordered_map<std::string, std::string> &config = {},
      std::vector<std::unique_ptr<OperatorOption>> options = {}) {
    return Operator(uri, config, std::move(options));
  }

  // Disable copy and assign
  Operator(const Operator &) = delete;
  Operator &operator=(const Operator &) = delete;

  // Enable move
  Operator(Operator &&other) noexcept;
  Operator &operator=(Operator &&other) noexcept;

  ~Operator() noexcept;

  /**
   * @brief Check if the operator is available
   *
   * @return true if the operator is available, false otherwise
   */
  bool Available() const;

  /**
   * @brief Read data from the operator
   * @note The operation will make unnecessary copy. So we recommend to use the
   * `GetReader` method.
   *
   * @param path The path of the data
   * @return The data read from the operator
   */
  std::string Read(std::string_view path);

  /**
   * @brief Read data from the operator with extra options
   *
   * @param path The path of the data
   * @param options The read options
   * @return The data read from the operator
   */
  std::string Read(std::string_view path, const ReadOptions &options);

  /**
   * @brief Write data to the operator
   *
   * @param path The path of the data
   * @param data The data to write
   */
  void Write(std::string_view path, std::string_view data);

  /**
   * @brief Write data to the operator with extra options
   *
   * @param path The path of the data
   * @param data The data to write
   * @param options The write options
   */
  void Write(std::string_view path, std::string_view data,
             const WriteOptions &options);

  /**
   * @brief Read data from the operator
   *
   * @note Either `GetReader` overload throws an `IsADirectory` error when its
   * metadata lookup reports a directory.
   *
   * @param path The path of the data
   * @return The reader of the data
   */
  Reader GetReader(std::string_view path);
  Reader GetReader(std::string_view path, const ReaderOptions &options);
  Writer GetWriter(std::string_view path);
  Writer GetWriter(std::string_view path, const WriteOptions &options);

  /**
   * @brief Check if the path exists
   *
   * @param path The path to check
   * @return true if the path exists, false otherwise
   */
  [[deprecated("Use Exists() instead.")]]
  bool IsExist(std::string_view path);

  /**
   * @brief Check if the path exists
   *
   * @param path The path to check
   * @return true if the path exists, false otherwise
   */
  bool Exists(std::string_view path);

  /**
   * @brief Create a directory
   *
   * @param path The path of the directory
   */
  void CreateDir(std::string_view path);

  /**
   * @brief Copy a file from src to dst.
   *
   * @param src The source path
   * @param dst The destination path
   */
  void Copy(std::string_view src, std::string_view dst);
  void Copy(std::string_view src, std::string_view dst,
            const CopyOptions &options);

  /**
   * @brief Compose complete source objects into target in order.
   *
   * The input list must be non-empty, and `target` must not be one of the
   * sources. Composition preserves every source object.
   *
   * Requires `opendal::Capability::compose`. Throws a `std::exception` whose
   * `what()` starts with `Unsupported` when the service does not support
   * compose, `ConfigInvalid` when `sources` is empty, `IsSameFile` when
   * `target` is one of `sources`, or `IsADirectory` when `target` or a source
   * is a directory path. Calling `Compose` on an uninitialized or moved-from
   * `Operator` throws `std::logic_error`.
   *
   * @param sources The ordered source object paths to compose
   * @param target The destination object path
   * @return The metadata of the composed destination object
   */
  Metadata Compose(const std::vector<std::string> &sources,
                   std::string_view target);

  /**
   * @brief Compose complete source objects into target with destination
   * options.
   *
   * Requires `opendal::Capability::compose` and the corresponding capability
   * for any enabled destination option in `options`.
   *
   * Throws a `std::exception` whose `what()` starts with `Unsupported` when a
   * required capability is absent, `ConfigInvalid` when `sources` is empty or
   * `options.if_not_changed` contains neither a version nor a non-weak ETag,
   * `ConditionNotMatch` when a destination condition is false or
   * `options.if_not_changed` conflicts with `if_match` or `if_version_match`,
   * `IsSameFile` when `target` is one of `sources`, or `IsADirectory` when
   * `target` or a source is a directory path. Calling `Compose` on an
   * uninitialized or moved-from `Operator` throws `std::logic_error`.
   *
   * @param sources The ordered source object paths to compose
   * @param target The destination object path
   * @param options The destination compose options
   * @return The metadata of the composed destination object
   */
  Metadata Compose(const std::vector<std::string> &sources,
                   std::string_view target, const ComposeOptions &options);

  /**
   * @brief Compose complete source objects with per-source options into target
   * in order.
   *
   * Requires `opendal::Capability::compose` and the corresponding capability
   * for any enabled source option in `sources`.
   *
   * Throws a `std::exception` whose `what()` starts with `Unsupported` when a
   * required capability is absent, `ConfigInvalid` when `sources` is empty or a
   * source `if_not_changed` contains neither a version nor a non-weak ETag,
   * `ConditionNotMatch` when a source condition is false or a source
   * `if_not_changed` conflicts with its `version` or `if_match`, `IsSameFile`
   * when `target` is one of `sources`, or `IsADirectory` when `target` or a
   * source is a directory path. Calling `ComposeSources` on an uninitialized or
   * moved-from `Operator` throws `std::logic_error`.
   *
   * @param sources The ordered source objects and per-source options
   * @param target The destination object path
   * @return The metadata of the composed destination object
   */
  Metadata ComposeSources(const std::vector<ComposeSource> &sources,
                          std::string_view target);

  /**
   * @brief Compose complete source objects with per-source and destination
   * options into target in order.
   *
   * Requires `opendal::Capability::compose` and the corresponding capabilities
   * for any enabled source or destination options.
   *
   * Throws a `std::exception` whose `what()` starts with `Unsupported` when a
   * required capability is absent, `ConfigInvalid` when `sources` is empty or
   * any `if_not_changed` contains neither a version nor a non-weak ETag,
   * `ConditionNotMatch` when a source or destination condition is false or
   * conflicts with `if_not_changed`, `IsSameFile` when `target` is one of
   * `sources`, or `IsADirectory` when `target` or a source is a directory path.
   * Calling `ComposeSources` on an uninitialized or moved-from `Operator`
   * throws `std::logic_error`.
   *
   * @param sources The ordered source objects and per-source options
   * @param target The destination object path
   * @param options The destination compose options
   * @return The metadata of the composed destination object
   */
  Metadata ComposeSources(const std::vector<ComposeSource> &sources,
                          std::string_view target,
                          const ComposeOptions &options);

  /**
   * @brief Rename a file from src to dst.
   *
   * @param src The source path
   * @param dst The destination path
   */
  void Rename(std::string_view src, std::string_view dst);
  void Rename(std::string_view src, std::string_view dst,
              const RenameOptions &options);

  /**
   * @brief Restore a file from its latest deleted state.
   *
   * Calling `Restore` on an already-live file succeeds. Calling it when no live
   * file or recoverable deletion state exists throws a `std::exception` whose
   * `what()` starts with `NotFound`.
   *
   * Requires `opendal::Capability::restore`. Throws a `std::exception` whose
   * `what()` starts with `Unsupported` when the service does not support
   * restore, or `IsADirectory` when `path` is a directory. Calling `Restore` on
   * an uninitialized or moved-from `Operator` throws `std::logic_error`.
   *
   * @param path The path of the file to restore
   */
  void Restore(std::string_view path);

  /**
   * @brief Restore a file with extra options.
   *
   * Requires `opendal::Capability::restore`. Setting `RestoreOptions::version`
   * requires `opendal::Capability::restore_with_version`, and setting
   * `RestoreOptions::if_not_exists` requires
   * `opendal::Capability::restore_with_if_not_exists` together with
   * `RestoreOptions::version`.
   *
   * Throws a `std::exception` whose `what()` starts with `ConfigInvalid` when
   * `if_not_exists` is set without `version`, `Unsupported` when a required
   * capability is absent, `ConditionNotMatch` when `if_not_exists` is set and a
   * file currently exists at `path`, `NotFound` when the selected version does
   * not exist or, without a version, no live file or recoverable deletion state
   * exists, or `IsADirectory` when `path` is a directory. If the selected
   * version is missing and the condition also fails, which error is reported is
   * unspecified. Calling `Restore` on an uninitialized or moved-from `Operator`
   * throws `std::logic_error`.
   *
   * @param path The path of the file to restore
   * @param options The restore options
   */
  void Restore(std::string_view path, const RestoreOptions &options);

  /**
   * @brief Remove a file or directory
   *
   * @param path The path of the file or directory
   */
  void Remove(std::string_view path);
  void Remove(std::string_view path, const DeleteOptions &options);
  Deleter GetDeleter();
  Deleter GetDeleter(const DeleterOptions &options);

  /**
   * @brief Get the metadata of a file or directory
   *
   * @param path The path of the file or directory
   * @return The metadata of the file or directory
   */
  Metadata Stat(std::string_view path);
  Metadata Stat(std::string_view path, const StatOptions &options);

  /**
   * @brief List the entries of a directory
   * @note The returned entries are sorted by name.
   *
   * @param path The path of the directory
   * @return The entries of the directory
   */
  std::vector<Entry> List(std::string_view path);
  std::vector<Entry> List(std::string_view path, const ListOptions &options);

  Lister GetLister(std::string_view path);
  Lister GetLister(std::string_view path, const ListOptions &options);
  Capability Info();

  /// Get the storage properties of the composed operator.
  Hints GetHints() const;

  private:
   /// @cond
   friend struct TestOperatorAccess;
   explicit Operator(ffi::Operator *pointer) noexcept;
   /// @endcond
   void Destroy() noexcept;

   ffi::Operator *operator_{nullptr};
 };

/**
 * @class Reader
 * @brief Reader is designed to read data from the operator.
 * @details It provides basic read and seek operations with a stream-like
 * interface.
 * @code{.cpp}
 * opendal::ReaderStream stream(op.GetReader("path"));
 * @endcode
 */
class Reader {
 public:
  Reader(Reader &&other) noexcept;

  ~Reader() noexcept;

  std::streamsize Read(void *s, std::streamsize n);

  std::streamsize ReadAt(void *s, std::streamsize n, uint64_t offset);

  std::streampos Seek(std::streamoff off, std::ios_base::seekdir way);

 private:
  friend class Operator;

  Reader(ffi::Reader *pointer) noexcept;

  void Destroy() noexcept;

  ffi::Reader *reader_{nullptr};
};

/**
 * @class Writer
 * @brief Writer is designed to write a sequence of byte buffers to an object.
 *
 * Call Close to commit the object. OpenDAL selects the service's appropriate
 * implementation, including multipart uploads when supported.
 */
class Writer {
 public:
  Writer(Writer &&other) noexcept;

  ~Writer() noexcept;

  void Write(std::string_view data);

  void Flush();

  void Close();

 private:
  friend class Operator;

  Writer(ffi::Writer *pointer) noexcept;

  void Destroy() noexcept;

  ffi::Writer *writer_{nullptr};
};

/**
 * @class Deleter
 * @brief Deleter continuously removes content from storage.
 *
 * It leverages batch deletion capabilities provided by storage services when
 * supported. Call Close to wait for all accepted deletions to complete.
 */
class Deleter {
 public:
  Deleter(Deleter &&other) noexcept;

  /**
   * @brief Release the deleter handle without calling Close.
   *
   * Pending work may be discarded. Requests already issued to the service may
   * still complete.
   */
  ~Deleter() noexcept;

  /**
   * @brief Submit a path for deletion with default options.
   *
   * A successful call accepts the entry. Call Close to wait for all accepted
   * deletions to complete. When concurrent is greater than 1, an error
   * (including one from an earlier background task) leaves the current entry
   * unaccepted.
   *
   * @param path The path of the file or directory to delete
   */
  void Remove(std::string_view path);

  /**
   * @brief Submit a path for deletion with extra options.
   *
   * Remove throws on option or capability validation errors. If a condition
   * fails, Remove or Close throws a std::exception whose what() starts with
   * `ConditionNotMatch`.
   *
   * A successful call accepts the entry. Call Close to wait for all accepted
   * deletions to complete. When concurrent is greater than 1, an error
   * (including one from an earlier background task) leaves the current entry
   * unaccepted.
   *
   * @param path The path of the file or directory to delete
   * @param options The per-entry delete options
   */
  void Remove(std::string_view path, const DeleteOptions &options);

  /**
   * @brief Wait for all accepted deletions to complete.
   *
   * If Close fails on a valid Deleter, the handle remains valid for retries.
   * An unmet condition can fail again on retry. Discard the deleter to
   * abandon that entry and any other buffered work. Calling Close on a
   * moved-from Deleter throws std::logic_error.
   */
  void Close();

 private:
  friend class Operator;

  Deleter(ffi::Deleter *pointer) noexcept;

  void Destroy() noexcept;

  ffi::Deleter *deleter_{nullptr};
};

/**
 * @class ReaderStream
 * @brief ReaderStream is a stream wrapper of Reader which provides
 * `iostream` interface. It wraps the Reader to provide standard stream
 * operations.
 */
class ReaderStream : public std::istream {
 public:
  class ReaderStreamBuf : public std::streambuf {
   public:
    ReaderStreamBuf(Reader &&reader)
        : reader_(std::move(reader)),
          buffer_start_pos_(reader_.Seek(0, std::ios_base::cur)) {
      setg(buffer_, buffer_, buffer_);
    }

   protected:
    std::streamsize xsgetn(char *s, std::streamsize count) override {
      std::streamsize total_read = 0;

      while (total_read < count) {
        if (gptr() < egptr()) {
          std::streamsize available_bytes = egptr() - gptr();
          std::streamsize to_copy =
              (std::min)(available_bytes, count - total_read);
          std::memcpy(s + total_read, gptr(), to_copy);
          gbump(static_cast<int>(to_copy));
          total_read += to_copy;
          continue;
        }

        if (underflow() == traits_type::eof()) break;
      }

      return total_read;
    }

    int_type underflow() override {
      if (gptr() < egptr()) {
        return traits_type::to_int_type(*gptr());
      }

      // Advance past the exhausted buffer before reading so EOF or a failed
      // read leaves the buffer empty at the underlying reader position.
      buffer_start_pos_ += static_cast<std::streamoff>(egptr() - eback());
      setg(buffer_, buffer_, buffer_);

      std::streamsize n = reader_.Read(buffer_, sizeof(buffer_));
      if (n <= 0) {
        return traits_type::eof();
      }

      setg(buffer_, buffer_, buffer_ + n);
      return traits_type::to_int_type(*gptr());
    }

    int_type uflow() override {
      int_type result = underflow();
      if (result != traits_type::eof()) {
        gbump(1);
      }
      return result;
    }

    std::streampos seekoff(std::streamoff off, std::ios_base::seekdir dir,
                           std::ios_base::openmode which) override {
      if ((which & std::ios_base::in) == 0) {
        return pos_type(off_type(-1));
      }

      const std::streamoff buffer_start =
          static_cast<std::streamoff>(buffer_start_pos_);
      const std::streamoff buffer_len =
          static_cast<std::streamoff>(egptr() - eback());
      const std::streamoff cur_pos =
          buffer_start + static_cast<std::streamoff>(gptr() - eback());

      if (dir == std::ios_base::cur && off == 0) {
        return pos_type(cur_pos);
      }

      if (dir == std::ios_base::beg || dir == std::ios_base::cur) {
        std::streamoff target = 0;
        if (dir == std::ios_base::beg) {
          if (off < 0) {
            return pos_type(off_type(-1));
          }
          target = off;
        } else {
          if (cur_pos < 0 ||
              (off > 0 &&
               off > (std::numeric_limits<std::streamoff>::max)() - cur_pos)) {
            return pos_type(off_type(-1));
          }
          target = cur_pos + off;
          if (target < 0) {
            return pos_type(off_type(-1));
          }
        }

        if (target >= buffer_start && target - buffer_start <= buffer_len) {
          setg(eback(), eback() + (target - buffer_start), egptr());
          return pos_type(target);
        }

        try {
          std::streampos new_pos = reader_.Seek(target, std::ios_base::beg);
          buffer_start_pos_ = new_pos;
          setg(buffer_, buffer_, buffer_);
          return new_pos;
        } catch (const std::exception &) {
          return pos_type(off_type(-1));
        }
      }

      if (dir == std::ios_base::end) {
        try {
          std::streampos new_pos = reader_.Seek(off, std::ios_base::end);
          buffer_start_pos_ = new_pos;
          setg(buffer_, buffer_, buffer_);
          return new_pos;
        } catch (const std::exception &) {
          return pos_type(off_type(-1));
        }
      }

      return pos_type(off_type(-1));
    }

    std::streampos seekpos(std::streampos pos,
                           std::ios_base::openmode which) override {
      return seekoff(static_cast<std::streamoff>(pos), std::ios_base::beg,
                     which);
    }

   private:
    Reader reader_;
    char buffer_[8192];
    std::streampos buffer_start_pos_;
  };

  ReaderStream(Reader &&reader)
      : std::istream(&buf_), buf_(std::move(reader)) {}

 private:
  ReaderStreamBuf buf_;
};

/**
 * @class Lister
 * @brief Lister is designed to list the entries of a directory.
 * @details It provides next operation to get the next entry. You can also use
 * it like an iterator.
 * @code{.cpp}
 * auto lister = op.GetLister("dir/");
 * for (const auto &entry : lister) {
 *   // Do something with entry
 * }
 * @endcode
 */
class Lister {
 public:
  Lister(Lister &&other) noexcept;

  ~Lister() noexcept;

  /**
   * @class ListerIterator
   * @brief ListerIterator is an iterator of Lister.
   * @note It's an undefined behavior to make multiple iterators from one
   * Lister.
   */
  class Iterator {
   public:
    using iterator_category = std::input_iterator_tag;
    using value_type = Entry;
    using difference_type = std::ptrdiff_t;
    using pointer = Entry *;
    using reference = Entry &;

    Iterator(Lister &lister) : lister_{lister} {
      current_entry_ = lister_.Next();
    }

    Entry operator*() { return current_entry_.value(); }

    Iterator &operator++() {
      if (current_entry_) {
        current_entry_ = lister_.Next();
      }
      return *this;
    }

    bool operator==(const Iterator &other) const noexcept {
      if (!current_entry_.has_value() && !other.current_entry_.has_value()) {
        return true;
      }
      return current_entry_.has_value() && other.current_entry_.has_value() &&
             &lister_ == &other.lister_;
    }

    bool operator!=(const Iterator &other) const noexcept {
      return !(*this == other);
    }

   protected:
    // Only used for end iterator
    Iterator(Lister &lister, bool /*end*/) noexcept : lister_(lister) {}

   private:
    friend class Lister;

    Lister &lister_;
    std::optional<Entry> current_entry_;
  };

  /**
   * @brief Get the next entry of the lister
   *
   * @return The next entry of the lister
   */
  std::optional<Entry> Next();

  Iterator begin() { return Iterator(*this); }
  Iterator end() { return Iterator(*this, true); }

 private:
  friend class Operator;

  Lister(ffi::Lister *pointer) noexcept;

  void Destroy() noexcept;

  ffi::Lister *lister_{nullptr};
};

}  // namespace opendal
