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

#ifndef _OPENDAL_H
#define _OPENDAL_H

#include <stdint.h>
#include <stddef.h>
#include <stdbool.h>

/**
 * Seek from the start of the stream.
 */
#define OPENDAL_SEEK_SET 0

/**
 * Seek relative to the current stream position.
 */
#define OPENDAL_SEEK_CUR 1

/**
 * Seek relative to the end of the stream.
 */
#define OPENDAL_SEEK_END 2

/**
 * \brief The error code for all opendal APIs in C binding.
 * \todo The error handling is not complete, the error with error message will be
 * added in the future.
 */
typedef enum opendal_code {
  /**
   * returning it back. For example, s3 returns an internal service error.
   */
  OPENDAL_UNEXPECTED,
  /**
   * Underlying service doesn't support this operation.
   */
  OPENDAL_UNSUPPORTED,
  /**
   * The config for backend is invalid.
   */
  OPENDAL_CONFIG_INVALID,
  /**
   * The given path is not found.
   */
  OPENDAL_NOT_FOUND,
  /**
   * The given path doesn't have enough permission for this operation
   */
  OPENDAL_PERMISSION_DENIED,
  /**
   * The given path is a directory.
   */
  OPENDAL_IS_A_DIRECTORY,
  /**
   * The given path is not a directory.
   */
  OPENDAL_NOT_A_DIRECTORY,
  /**
   * The given path already exists thus we failed to the specified operation on it.
   */
  OPENDAL_ALREADY_EXISTS,
  /**
   * Requests that sent to this path is over the limit, please slow down.
   */
  OPENDAL_RATE_LIMITED,
  /**
   * The given file paths are same.
   */
  OPENDAL_IS_SAME_FILE,
  /**
   * A condition supplied through the OpenDAL operation evaluated to false.
   */
  OPENDAL_CONDITION_NOT_MATCH,
  /**
   * The range of the content is not satisfied.
   */
  OPENDAL_RANGE_NOT_SATISFIED,
  /**
   * The operation conflicts with the current or transitional state of the resource.
   */
  OPENDAL_CONFLICT,
  /**
   * The operation was cancelled via an `opendal_cancel_token`.
   */
  OPENDAL_CANCELLED,
  /**
   * A checksum did not match the expected value.
   */
  OPENDAL_CHECKSUM_MISMATCH,
} opendal_code;

typedef struct opendal_presigned_request_inner opendal_presigned_request_inner;

/**
 * \brief An opaque, thread-safe token used to cancel in-flight OpenDAL operations.
 *
 * Pass a token created with `opendal_cancel_token_new()` to any `*_with_cancel`
 * function. Calling `opendal_cancel_token_cancel()` from another thread wakes
 * waiting operations and causes them to drop their in-flight work and return
 * `OPENDAL_CANCELLED`.
 *
 * A single token may be shared across multiple concurrent operations, and
 * cancelling it is idempotent. Free the token with `opendal_cancel_token_free()`
 * only after all operations using it have returned.
 *
 * @see opendal_cancel_token_new()
 * @see opendal_cancel_token_cancel()
 * @see opendal_cancel_token_is_cancelled()
 * @see opendal_cancel_token_free()
 */
typedef struct opendal_cancel_token {
  /**
   * The pointer to the internal Rust cancel token state.
   * Only touch this on judging whether it is NULL.
   */
  void *inner;
} opendal_cancel_token;

/**
 * \brief opendal_bytes carries raw-bytes with its length
 *
 * The opendal_bytes type is a C-compatible substitute for Vec type in Rust.
 * For buffers returned by OpenDAL C APIs, call opendal_bytes_free() to free
 * the heap memory and avoid memory leaks. If you reuse an `opendal_bytes`
 * output variable across multiple read calls, call `opendal_bytes_free()`
 * on the previous result before passing it again as an output parameter.
 * For caller-owned input buffers passed to OpenDAL C APIs, the caller keeps
 * ownership and must not call opendal_bytes_free() on them.
 *
 * @see opendal_bytes_free
 */
typedef struct opendal_bytes {
  /**
   * Pointing to the byte array on heap
   */
  uint8_t *data;
  /**
   * The length of the byte array
   */
  uintptr_t len;
  /**
   * The capacity of the byte array
   */
  uintptr_t capacity;
} opendal_bytes;

/**
 * \brief The opendal error type for C binding, containing an error code and corresponding error
 * message.
 *
 * The normal operations returns a pointer to the opendal_error, and the **nullptr normally
 * represents no error has taken placed**. If any error has taken place, the caller should check
 * the error code and print the error message.
 *
 * The error code is represented in opendal_code, which is an enum on different type of errors.
 * The error messages is represented in opendal_bytes, which is a non-null terminated byte array.
 *
 * \note 1. The error message is on heap, so the error needs to be freed by the caller, by calling
 *       opendal_error_free. 2. The error message is not null terminated, so the caller should
 *       never use "%s" to print the error message.
 *
 * @see opendal_code
 * @see opendal_bytes
 * @see opendal_error_free
 */
typedef struct opendal_error {
  enum opendal_code code;
  struct opendal_bytes message;
} opendal_error;

/**
 * \brief Lister is designed to list entries at a given path in a blocking
 * manner.
 *
 * Users can construct a lister with `opendal_operator_list`,
 * `opendal_operator_list_with`, or `opendal_operator_list_with_cancel`.
 *
 * For examples, please see the comment section of opendal_operator_list()
 * @see opendal_operator_list()
 */
typedef struct opendal_lister {
  /**
   * The pointer to the internal Rust lister state.
   * Only touch this on judging whether it is NULL.
   */
  void *inner;
} opendal_lister;

/**
 * \brief opendal_list_entry is the entry under a path, which is listed from the opendal_lister
 *
 * For examples, please see the comment section of opendal_operator_list()
 * @see opendal_operator_list()
 * @see opendal_list_entry_path()
 * @see opendal_list_entry_name()
 */
typedef struct opendal_entry {
  /**
   * The pointer to the opendal::Entry in the Rust code.
   * Only touch this on judging whether it is NULL.
   */
  void *inner;
} opendal_entry;

/**
 * A native logging callback. Levels are DEBUG=0 (including TRACE), INFO=1,
 * WARN=2, and ERROR=3; these values are not glog severity values.
 *
 * File and message are non-null, NUL-terminated strings borrowed only for the
 * callback invocation. Copy any value retained after the callback returns.
 * Embedded NUL bytes are rendered as `\0`. An unavailable file is empty and
 * an unavailable line is zero.
 *
 * The callback must remain valid for the lifetime of the program, support
 * concurrent calls, and not unwind through the C ABI. Recursive logging from
 * the callback is not supported.
 */
typedef void (*opendal_log_callback)(int32_t level,
                                     const char *file,
                                     uint32_t line,
                                     const char *message);

/**
 * \brief The layers to apply when initializing an opendal_operator.
 *
 * \note This is also a heap-allocated struct, please free it after you use it.
 */
typedef struct opendal_operator_layers {
  /**
   * The pointer to the Vec<OperatorLayer> in the Rust code.
   * Only touch this on judging whether it is NULL.
   */
  void *inner;
} opendal_operator_layers;

/**
 * \brief Carries all metadata associated with a **path**.
 *
 * The metadata of the "thing" under a path. Please **only** use the opendal_metadata
 * with our provided API, e.g. opendal_metadata_content_length().
 *
 * \note The metadata is also heap-allocated, please call opendal_metadata_free() on this
 * to free the heap memory.
 *
 * @see opendal_metadata_free
 */
typedef struct opendal_metadata {
  /**
   * The pointer to the opendal::Metadata in the Rust code.
   * Only touch this on judging whether it is NULL.
   */
  void *inner;
} opendal_metadata;

/**
 * \brief User metadata associated with a **path**.
 */
typedef struct opendal_metadata_user_metadata {
  /**
   * The pointer to the user metadata in the Rust code.
   * Only touch this on judging whether it is NULL.
   */
  void *inner;
} opendal_metadata_user_metadata;

/**
 * \brief A user metadata key-value pair.
 */
typedef struct opendal_metadata_user_metadata_pair {
  /**
   * The key of the user metadata.
   */
  const char *key;
  /**
   * The value of the user metadata.
   */
  const char *value;
} opendal_metadata_user_metadata_pair;

/**
 * \brief Used to access almost all OpenDAL APIs. It represents an
 * operator that provides the unified interfaces provided by OpenDAL.
 *
 * @see opendal_operator_new This function construct the operator
 * @see opendal_operator_free This function frees the heap memory of the operator
 *
 * \note The opendal_operator owns an async `opendal::Operator` together with
 * the Tokio runtime handle used to drive its operations.
 *
 * \remark You may use the field `ptr` to check whether this is a NULL
 * operator.
 */
typedef struct opendal_operator {
  /**
   * The pointer to the internal Rust operator state.
   * Only touch this on judging whether it is NULL.
   */
  void *inner;
} opendal_operator;

/**
 * \brief The configuration for the initialization of opendal_operator.
 *
 * \note This is also a heap-allocated struct, please free it after you use it
 *
 * @see opendal_operator_new has an example of using opendal_operator_options
 * @see opendal_operator_options_new This function construct the operator
 * @see opendal_operator_options_free This function frees the heap memory of the operator
 * @see opendal_operator_options_set This function allow you to set the options
 */
typedef struct opendal_operator_options {
  /**
   * The pointer to the HashMap<String, String> in the Rust code.
   * Only touch this on judging whether it is NULL.
   */
  void *inner;
} opendal_operator_options;

/**
 * \brief A key-value pair for write user metadata.
 *
 * `opendal_write_options.user_metadata` points to an array of these pairs,
 * and the operation reads the first `user_metadata_len` of them. A pair whose
 * `key` or `value` is NULL is skipped.
 */
typedef struct opendal_write_user_metadata_pair {
  /**
   * The metadata key. A non-null key must point to a nul-terminated UTF-8
   * string that stays valid until the function that takes the options
   * returns.
   */
  const char *key;
  /**
   * The metadata value. A non-null value must point to a nul-terminated
   * UTF-8 string that stays valid until the function that takes the options
   * returns.
   */
  const char *value;
} opendal_write_user_metadata_pair;

/**
 * \brief Options for write operations.
 *
 * Each condition checks the file currently stored at the write path, and
 * the service evaluates it atomically with the write's visible commit:
 *
 * - A false condition fails the write with
 *   `OPENDAL_CONDITION_NOT_MATCH` and leaves the previously
 *   visible file unchanged.
 *   `opendal_operator_writer_with()` does not access storage, so depending on the
 *   service, a check against the stored file fails `opendal_writer_write()` or
 *   `opendal_writer_close()` on the returned writer.
 * - A condition the service does not advertise through its capability fails
 *   the write with `OPENDAL_UNSUPPORTED`; OpenDAL never
 *   silently drops a condition. A service that cannot preserve a
 *   combination of conditions also returns `OPENDAL_UNSUPPORTED`.
 * - A service-side conflict unrelated to these conditions surfaces as
 *   `OPENDAL_CONFLICT`.
 *
 * See the conditional operation specification
 * for the complete cross-operation contract.
 *
 * Use `opendal_write_options_new()` to construct and `opendal_write_options_free()` to free.
 *
 * A caller that declares the struct itself must initialize every member, for
 * example with `opendal_write_options opts = {0};`, because a function that takes
 * these options reads every member, also one whose `has_*` member is false.
 *
 * @see opendal_operator_write_with
 * @see opendal_write_options_new
 * @see opendal_write_options_free
 * @see opendal_write_options_set_append
 * @see opendal_write_options_set_cache_control
 * @see opendal_write_options_set_content_type
 * @see opendal_write_options_set_content_disposition
 * @see opendal_write_options_set_content_encoding
 * @see opendal_write_options_set_if_match
 * @see opendal_write_options_set_if_none_match
 * @see opendal_write_options_set_if_not_exists
 * @see opendal_write_options_set_concurrent
 * @see opendal_write_options_set_chunk
 * @see opendal_write_options_set_user_metadata
 */
typedef struct opendal_write_options {
  /**
   * Sets append mode for this operation.
   *
   * ### Capability
   *
   * Check `opendal_capability.write_can_append` before using this option.
   *
   * ### Behavior
   *
   * - By default, write operations overwrite existing files
   * - When append is set to true:
   *   - New data will be appended to the end of existing file
   *   - If file doesn't exist, it will be created
   * - If not supported, will return an error
   *
   * This operation allows adding data to existing files instead of overwriting them.
   */
  bool append;
  /**
   * Sets Cache-Control header for this write operation.
   *
   * ### Capability
   *
   * Check `opendal_capability.write_with_cache_control` before using this feature.
   *
   * ### Behavior
   *
   * - If supported, sets Cache-Control as system metadata on the target file
   * - The value should follow HTTP Cache-Control header format
   * - If not supported, the value will be ignored
   *
   * This operation allows controlling caching behavior for the written content.
   *
   * ### Use Cases
   *
   * - Setting browser cache duration
   * - Configuring CDN behavior
   * - Optimizing content delivery
   * - Managing cache invalidation
   *
   * ### References
   *
   * - [MDN Cache-Control](https://developer.mozilla.org/en-US/docs/Web/HTTP/Headers/Cache-Control)
   * - [RFC 7234 Section 5.2](https://tools.ietf.org/html/rfc7234#section-5.2)
   *
   * NULL means unset. A non-NULL value must point to a readable, nul-terminated
   * UTF-8 string. `opendal_write_options_set_cache_control()` stores this pointer
   * without copying the string, and `opendal_write_options_free()` does not free it,
   * so the string must stay valid until the function that takes these options
   * returns.
   */
  const char *cache_control;
  /**
   * Sets `Content-Type` header for this write operation.
   *
   * ## Capability
   *
   * Check `opendal_capability.write_with_content_type` before using this feature.
   *
   * ### Behavior
   *
   * - If supported, sets Content-Type as system metadata on the target file
   * - The value should follow MIME type format (e.g. "text/plain", "image/jpeg")
   * - If not supported, the value will be ignored
   *
   * This operation allows specifying the media type of the content being written.
   *
   * NULL means unset. A non-NULL value must point to a readable, nul-terminated
   * UTF-8 string. `opendal_write_options_set_content_type()` stores this pointer
   * without copying the string, and `opendal_write_options_free()` does not free it,
   * so the string must stay valid until the function that takes these options
   * returns.
   */
  const char *content_type;
  /**
   * Sets Content-Disposition header for this write request.
   *
   * ### Capability
   *
   * Check `opendal_capability.write_with_content_disposition` before using this feature.
   *
   * ### Behavior
   *
   * - If supported, sets Content-Disposition as system metadata on the target file
   * - The value should follow HTTP Content-Disposition header format
   * - Common values include:
   *   - `inline` - Content displayed within browser
   *   - `attachment` - Content downloaded as file
   *   - `attachment; filename="example.jpg"` - Downloaded with specified filename
   * - If not supported, the value will be ignored
   *
   * This operation allows controlling how the content should be displayed or downloaded.
   *
   * NULL means unset. A non-NULL value must point to a readable, nul-terminated
   * UTF-8 string. `opendal_write_options_set_content_disposition()` stores this
   * pointer without copying the string, and `opendal_write_options_free()` does not
   * free it, so the string must stay valid until the function that takes these
   * options returns.
   */
  const char *content_disposition;
  /**
   * Sets Content-Encoding header for this write request.
   *
   * ### Capability
   *
   * Check `opendal_capability.write_with_content_encoding` before using this feature.
   *
   * ### Behavior
   *
   * - If supported, sets Content-Encoding as system metadata on the target file
   * - The value should follow HTTP Content-Encoding header format
   * - Common values include:
   *   - `gzip` - Content encoded using gzip compression
   *   - `deflate` - Content encoded using deflate compression
   *   - `br` - Content encoded using Brotli compression
   *   - `identity` - No encoding applied (default value)
   * - If not supported, the value will be ignored
   *
   * This operation allows specifying the encoding applied to the content being written.
   *
   * NULL means unset. A non-NULL value must point to a readable, nul-terminated
   * UTF-8 string. `opendal_write_options_set_content_encoding()` stores this pointer
   * without copying the string, and `opendal_write_options_free()` does not free it,
   * so the string must stay valid until the function that takes these options
   * returns.
   */
  const char *content_encoding;
  /**
   * Write only when the file at the write path has this exact ETag.
   *
   * The condition succeeds when the file exists and its ETag equals this
   * value. A file with a different ETag, or a missing file, fails the
   * write with `OPENDAL_CONDITION_NOT_MATCH`. Only concrete
   * ETag values are portable; a wildcard such as `"*"` has no portable
   * meaning here.
   *
   * The operation returns `OPENDAL_UNSUPPORTED` when the
   * service does not advertise `opendal_capability.write_with_if_match`.
   *
   * NULL means unset. A non-NULL value must point to a readable, nul-terminated
   * UTF-8 string. `opendal_write_options_set_if_match()` stores this pointer without
   * copying the string, and `opendal_write_options_free()` does not free it, so the
   * string must stay valid until the function that takes these options returns.
   */
  const char *if_match;
  /**
   * Write only when the file at the write path does not have this ETag.
   *
   * With a concrete ETag value, the condition succeeds when the file has
   * a different ETag or does not exist; the write then replaces or
   * creates the file. A file whose ETag equals this value fails the write
   * with `OPENDAL_CONDITION_NOT_MATCH`. Only concrete ETag
   * values are portable; a wildcard such as `"*"` has no portable meaning
   * here.
   *
   * The operation returns `OPENDAL_UNSUPPORTED` when the
   * service does not advertise
   * `opendal_capability.write_with_if_none_match`. Some services, such
   * as `s3`, support `if_not_exists` but not `if_none_match`; use
   * `if_not_exists` when you only need to guard against
   * an existing file.
   *
   * NULL means unset. A non-NULL value must point to a readable, nul-terminated
   * UTF-8 string. `opendal_write_options_set_if_none_match()` stores this pointer
   * without copying the string, and `opendal_write_options_free()` does not free it,
   * so the string must stay valid until the function that takes these options
   * returns.
   */
  const char *if_none_match;
  /**
   * Write only when no file exists at the write path.
   *
   * The condition succeeds when the path is empty, so the write creates
   * the file. An existing file fails the write with
   * `OPENDAL_CONDITION_NOT_MATCH`.
   *
   * The operation returns `OPENDAL_UNSUPPORTED` when the
   * service does not advertise
   * `opendal_capability.write_with_if_not_exists`.
   */
  bool if_not_exists;
  /**
   * Sets concurrent write operations for this writer.
   *
   * ## Behavior
   *
   * - By default, OpenDAL writes files sequentially
   * - `0` has the same behavior as `1`
   * - When concurrent is greater than `1`:
   *   - Multiple write operations can execute in parallel
   *   - Write operations return immediately without waiting if tasks space are available
   *   - Close operation ensures all writes complete in order
   *   - Memory usage increases with concurrency level
   * - If not supported, falls back to sequential writes
   *
   * `opendal_operator_write_with()` without `chunk` passes the whole buffer to the
   * service writer as one write. A service that splits the buffer internally, such
   * as `fs` with `direct_io` on Linux, can write the parts concurrently.
   *
   * This feature significantly improves performance when:
   * - Writing large files
   * - Network latency is high
   * - Storage service supports concurrent uploads like multipart uploads
   *
   * ## Performance Impact
   *
   * Setting appropriate concurrency can:
   * - Increase write throughput
   * - Reduce total write time
   * - Better utilize available bandwidth
   * - Trade memory for performance
   *
   * `0` is the default.
   */
  uintptr_t concurrent;
  /**
   * Whether `chunk` has been set.
   */
  bool has_chunk;
  /**
   * Sets chunk size for buffered writes.
   *
   * ### Capability
   *
   * Check `opendal_capability.write_multi_min_size` and
   * `opendal_capability.write_multi_max_size` for size limits.
   *
   * ### Behavior
   *
   * - By default, OpenDAL buffers data until it reaches the service's
   *   `opendal_capability.write_multi_min_size` and then writes everything
   *   buffered at once; a service without that minimum receives each write
   *   as it arrives
   * - `0` has the same behavior as leaving it unset
   * - When chunk size is set:
   *   - Data will be buffered until reaching chunk size
   *   - Each chunk reaches the service writer as one write; a service may
   *     add requests, such as the ones that start and complete an S3
   *     multipart upload
   *   - Last chunk may be smaller than chunk size
   * - Important considerations:
   *   - Some services require minimum chunk sizes, so OpenDAL raises a chunk
   *     size below `opendal_capability.write_multi_min_size` to that minimum
   *     and lowers one above `opendal_capability.write_multi_max_size` to
   *     that maximum
   *   - Smaller chunks increase API calls and costs
   *   - Larger chunks increase memory usage, but improve performance and reduce costs
   *
   * ### Performance Impact
   *
   * Setting appropriate chunk size can:
   * - Reduce number of API calls
   * - Improve overall throughput
   * - Lower operation costs
   * - Better utilize network bandwidth
   *
   * `has_chunk` controls whether this value applies.
   */
  uintptr_t chunk;
  /**
   * Sets user metadata for this write request.
   *
   * ### Capability
   *
   * Check `opendal_capability.write_with_user_metadata` before using this feature.
   *
   * ### Behavior
   *
   * - If supported, the user metadata will be attached to the object during write
   * - Accepts key-value pairs where both key and value are strings
   * - Some services, such as `s3`, return keys in lowercase
   * - Services may have limitations for user metadata, for example:
   *   - Key length is typically limited (e.g., 1024 bytes)
   *   - Value length is typically limited (e.g., 4096 bytes)
   *   - Total metadata size might be limited
   *   - Some characters might be forbidden in keys
   * - If not supported, the metadata will be ignored
   *
   * User metadata provides a way to attach custom metadata to objects during write operations.
   * When the service exposes user metadata, `opendal_metadata_get_user_metadata()`
   * on the result of a later `opendal_operator_stat()` returns it.
   *
   * NULL or a `user_metadata_len` of `0` means unset.
   * `opendal_write_options_set_user_metadata()` stores this pointer without copying
   * the pairs or their strings, and `opendal_write_options_free()` does not free
   * them, so they must stay valid until the function that takes these options
   * returns. A pair whose `key` or `value` is NULL is skipped, and a later pair
   * replaces an earlier pair with the same key.
   */
  const struct opendal_write_user_metadata_pair *user_metadata;
  /**
   * The number of pairs at `user_metadata`.
   */
  uintptr_t user_metadata_len;
} opendal_write_options;

/**
 * \brief Options for read operations.
 *
 * Each condition checks the file being read, and every condition must hold
 * for the read to proceed. Once the option and capability checks pass, a
 * read that reaches storage fails with `OPENDAL_NOT_FOUND` for a
 * missing file, no matter which conditions are set. An existing file that
 * fails a condition returns `OPENDAL_CONDITION_NOT_MATCH`, and a
 * condition the service does not advertise through its capability returns
 * `OPENDAL_UNSUPPORTED`; OpenDAL never silently drops a
 * condition. A read with an empty range, such as one that
 * `opendal_read_options_set_range(opts, offset, 0)` sets, validates the read
 * options and capabilities, then returns an empty buffer without accessing
 * storage or evaluating conditions against the file.
 *
 * See the conditional operation specification
 * for the complete cross-operation contract.
 *
 * Use `opendal_read_options_new()` to construct and `opendal_read_options_free()` to free.
 *
 * A caller that declares the struct itself must initialize every member, for
 * example with `opendal_read_options opts = {0};`, because a function that takes
 * these options reads every member, also one whose `has_*` member is false.
 *
 * @see opendal_operator_read_with
 * @see opendal_read_options_new
 * @see opendal_read_options_free
 * @see opendal_read_options_set_range
 * @see opendal_read_options_set_range_from
 * @see opendal_read_options_set_version
 * @see opendal_read_options_set_if_match
 * @see opendal_read_options_set_if_none_match
 * @see opendal_read_options_set_if_modified_since
 * @see opendal_read_options_set_if_unmodified_since
 * @see opendal_read_options_set_concurrent
 * @see opendal_read_options_set_chunk
 * @see opendal_read_options_set_gap
 * @see opendal_read_options_set_content_length_hint
 * @see opendal_read_options_set_override_content_type
 * @see opendal_read_options_set_override_cache_control
 * @see opendal_read_options_set_override_content_disposition
 */
typedef struct opendal_read_options {
  /**
   * Read from this byte offset instead of from the start of the file.
   *
   * An offset at or beyond the end of the file can return an empty buffer or
   * fail the read, depending on the service and on `chunk`.
   */
  uint64_t offset;
  /**
   * Whether `length` has been set. Without it, the read continues to the end
   * of the file.
   */
  bool has_length;
  /**
   * Read this many bytes from `offset`.
   *
   * A `length` of `0` validates the other options, then returns an empty
   * buffer without accessing storage. When `length` is positive, a file that
   * ends before `offset` plus `length` fails the read.
   *
   * `has_length` controls whether this value applies.
   */
  uint64_t length;
  /**
   * Read the given version of the file instead of the current one.
   *
   * This selects which stored version the read returns; it is not a
   * condition on the file. A version that does not exist returns
   * `OPENDAL_NOT_FOUND`.
   *
   * Check `opendal_capability.read_with_version` before using this
   * option.
   *
   * NULL means unset. A non-NULL value must point to a readable, nul-terminated
   * UTF-8 string. `opendal_read_options_set_version()` stores this pointer without
   * copying the string, and `opendal_read_options_free()` does not free it, so the
   * string must stay valid until the function that takes these options returns.
   */
  const char *version;
  /**
   * Read only when the file has this exact ETag.
   *
   * The condition succeeds when the file exists and its ETag equals this
   * value. A file with a different ETag returns
   * `OPENDAL_CONDITION_NOT_MATCH`; a missing file returns
   * `OPENDAL_NOT_FOUND`. Only concrete ETag values are
   * portable; a wildcard such as `"*"` has no portable meaning here.
   *
   * The operation returns `OPENDAL_UNSUPPORTED` when the
   * service does not advertise `opendal_capability.read_with_if_match`.
   *
   * NULL means unset. A non-NULL value must point to a readable, nul-terminated
   * UTF-8 string. `opendal_read_options_set_if_match()` stores this pointer without
   * copying the string, and `opendal_read_options_free()` does not free it, so the
   * string must stay valid until the function that takes these options returns.
   */
  const char *if_match;
  /**
   * Read only when the file does not have this ETag.
   *
   * With a concrete ETag value, the condition succeeds when the file
   * exists with a different ETag. A file whose ETag equals this value
   * returns `OPENDAL_CONDITION_NOT_MATCH`; a missing file
   * returns `OPENDAL_NOT_FOUND`. Only concrete ETag values
   * are portable; a wildcard such as `"*"` has no portable meaning here.
   *
   * The operation returns `OPENDAL_UNSUPPORTED` when the
   * service does not advertise
   * `opendal_capability.read_with_if_none_match`.
   *
   * NULL means unset. A non-NULL value must point to a readable, nul-terminated
   * UTF-8 string. `opendal_read_options_set_if_none_match()` stores this pointer
   * without copying the string, and `opendal_read_options_free()` does not free it,
   * so the string must stay valid until the function that takes these options
   * returns.
   */
  const char *if_none_match;
  /**
   * Whether `if_modified_since` has been set.
   */
  bool has_if_modified_since;
  /**
   * Read only when the file was modified after this timestamp.
   *
   * The condition succeeds when the file exists and was modified after
   * this time. A file not modified since this time returns
   * `OPENDAL_CONDITION_NOT_MATCH`; a missing file returns
   * `OPENDAL_NOT_FOUND`.
   *
   * The operation returns `OPENDAL_UNSUPPORTED` when the
   * service does not advertise
   * `opendal_capability.read_with_if_modified_since`.
   *
   * Milliseconds since the Unix epoch. `has_if_modified_since` controls whether this
   * value applies. When it applies, a value out of range fails the operation with
   * `OPENDAL_CONFIG_INVALID`.
   */
  int64_t if_modified_since;
  /**
   * Whether `if_unmodified_since` has been set.
   */
  bool has_if_unmodified_since;
  /**
   * Read only when the file was not modified after this timestamp.
   *
   * The condition succeeds when the file exists and was not modified
   * after this time. A file modified after this time returns
   * `OPENDAL_CONDITION_NOT_MATCH`; a missing file returns
   * `OPENDAL_NOT_FOUND`.
   *
   * The operation returns `OPENDAL_UNSUPPORTED` when the
   * service does not advertise
   * `opendal_capability.read_with_if_unmodified_since`.
   *
   * Milliseconds since the Unix epoch. `has_if_unmodified_since` controls whether
   * this value applies. When it applies, a value out of range fails the operation
   * with `OPENDAL_CONFIG_INVALID`.
   */
  int64_t if_unmodified_since;
  /**
   * Set `concurrent` for the operation.
   *
   * OpenDAL reads a file without concurrency by default. This is not efficient for cases when users
   * read large chunks of data. By setting `concurrent` together with `chunk`, opendal will read
   * files concurrently on supported storage services.
   *
   * By setting `concurrent`, opendal will fetch chunks concurrently with
   * the given chunk size. Without `chunk`, OpenDAL does not read concurrently.
   * `0` has the same behavior as `1`.
   *
   * `0` is the default.
   */
  uintptr_t concurrent;
  /**
   * Whether `chunk` has been set.
   */
  bool has_chunk;
  /**
   * Set `chunk` for the operation.
   *
   * By default, OpenDAL reads the range with a single request instead of in chunks.
   * Users can set chunk
   * based on their own needs.
   * `0` has the same behavior as leaving it unset.
   *
   * A read with a positive `chunk` and an open-ended range, such as no range or one that
   * `opendal_read_options_set_range_from()` sets, first
   * stats the file to learn its length, unless `content_length_hint` is set.
   * That stat carries the read's version and conditions, so each of them
   * also needs its stat capability, such as
   * `opendal_capability.stat_with_if_modified_since` for
   * `if_modified_since`; otherwise the read returns
   * `OPENDAL_UNSUPPORTED`.
   *
   * `has_chunk` controls whether this value applies.
   */
  uintptr_t chunk;
  /**
   * Whether `gap` has been set.
   */
  bool has_gap;
  /**
   * A read selects one byte range, so `gap`, which merges nearby ranges, has
   * no effect.
   *
   * `has_gap` controls whether this value applies.
   */
  uintptr_t gap;
  /**
   * Whether `content_length_hint` has been set.
   */
  bool has_content_length_hint;
  /**
   * Known content length of the object.
   *
   * This is an execution hint that allows OpenDAL to avoid extra metadata
   * requests while planning reads. It must not be used as an object identity
   * or consistency condition.
   *
   * `has_content_length_hint` controls whether this value applies.
   */
  uint64_t content_length_hint;
  /**
   * Request a `content-type` response header override from services that
   * support it, including for presigned read requests.
   *
   * NULL means unset. A non-NULL value must point to a readable, nul-terminated
   * UTF-8 string. `opendal_read_options_set_override_content_type()` stores this
   * pointer without copying the string, and `opendal_read_options_free()` does not
   * free it, so the string must stay valid until the function that takes these
   * options returns.
   */
  const char *override_content_type;
  /**
   * Request a `cache-control` response header override from services that
   * support it, including for presigned read requests.
   *
   * NULL means unset. A non-NULL value must point to a readable, nul-terminated
   * UTF-8 string. `opendal_read_options_set_override_cache_control()` stores this
   * pointer without copying the string, and `opendal_read_options_free()` does not
   * free it, so the string must stay valid until the function that takes these
   * options returns.
   */
  const char *override_cache_control;
  /**
   * Request a `content-disposition` response header override from services
   * that support it, including for presigned read requests.
   *
   * NULL means unset. A non-NULL value must point to a readable, nul-terminated
   * UTF-8 string. `opendal_read_options_set_override_content_disposition()` stores
   * this pointer without copying the string, and `opendal_read_options_free()` does
   * not free it, so the string must stay valid until the function that takes these
   * options returns.
   */
  const char *override_content_disposition;
} opendal_read_options;

/**
 * \brief The result type returned by opendal's reader operation.
 *
 * \note The opendal_reader owns an async OpenDAL reader driven on the
 * operator's Tokio runtime handle.
 */
typedef struct opendal_reader {
  /**
   * The pointer to the internal Rust reader state.
   * Only touch this on judging whether it is NULL.
   */
  void *inner;
} opendal_reader;

/**
 * \brief Options for reader operations.
 *
 * Each condition checks the file being read, and every condition must hold
 * for the reader to produce data. Once the option and capability checks
 * pass, a read that reaches storage fails with
 * `OPENDAL_NOT_FOUND` for a missing file, no matter which
 * conditions are set. An existing file that fails a condition returns
 * `OPENDAL_CONDITION_NOT_MATCH`, and a condition the service does
 * not advertise through its capability returns
 * `OPENDAL_UNSUPPORTED`; OpenDAL never silently drops a
 * condition. Without a positive `chunk`, or with `content_length_hint` set,
 * `opendal_operator_reader_with()` checks the options and capabilities without
 * accessing storage, so a missing file or a failed condition surfaces when a
 * read from the returned reader reaches storage. With a positive `chunk` and no
 * `content_length_hint`, it first stats the file, so either can fail
 * `opendal_operator_reader_with()` instead. `opendal_reader_seek()` with
 * `OPENDAL_SEEK_END` also stats the file unless the reader knows the file's
 * length, from `content_length_hint`, the stat for `chunk`, an earlier
 * successful `OPENDAL_SEEK_END` seek, or an earlier read on a service that
 * reports it. Each such stat carries the reader's version and conditions, as
 * `chunk` describes.
 *
 * See the conditional operation specification
 * for the complete cross-operation contract.
 *
 * Use `opendal_reader_options_new()` to construct and `opendal_reader_options_free()` to free.
 *
 * A caller that declares the struct itself must initialize every member, for
 * example with `opendal_reader_options opts = {0};`, because a function that takes
 * these options reads every member, also one whose `has_*` member is false.
 *
 * @see opendal_operator_reader_with
 * @see opendal_reader_options_new
 * @see opendal_reader_options_free
 * @see opendal_reader_options_set_version
 * @see opendal_reader_options_set_if_match
 * @see opendal_reader_options_set_if_none_match
 * @see opendal_reader_options_set_if_modified_since
 * @see opendal_reader_options_set_if_unmodified_since
 * @see opendal_reader_options_set_content_length_hint
 * @see opendal_reader_options_set_concurrent
 * @see opendal_reader_options_set_chunk
 * @see opendal_reader_options_set_gap
 * @see opendal_reader_options_set_prefetch
 */
typedef struct opendal_reader_options {
  /**
   * Read the given version of the file instead of the current one.
   *
   * This selects which stored version the reader returns; it is not a
   * condition on the file. A version that does not exist returns
   * `OPENDAL_NOT_FOUND`.
   *
   * Check `opendal_capability.read_with_version` before using this
   * option.
   *
   * NULL means unset. A non-NULL value must point to a readable, nul-terminated
   * UTF-8 string. `opendal_reader_options_set_version()` stores this pointer without
   * copying the string, and `opendal_reader_options_free()` does not free it, so the
   * string must stay valid until the function that takes these options returns.
   */
  const char *version;
  /**
   * Read only when the file has this exact ETag.
   *
   * The condition succeeds when the file exists and its ETag equals this
   * value. A file with a different ETag returns
   * `OPENDAL_CONDITION_NOT_MATCH`; a missing file returns
   * `OPENDAL_NOT_FOUND`. Only concrete ETag values are
   * portable; a wildcard such as `"*"` has no portable meaning here.
   *
   * The operation returns `OPENDAL_UNSUPPORTED` when the
   * service does not advertise `opendal_capability.read_with_if_match`.
   *
   * NULL means unset. A non-NULL value must point to a readable, nul-terminated
   * UTF-8 string. `opendal_reader_options_set_if_match()` stores this pointer
   * without copying the string, and `opendal_reader_options_free()` does not free
   * it, so the string must stay valid until the function that takes these options
   * returns.
   */
  const char *if_match;
  /**
   * Read only when the file does not have this ETag.
   *
   * With a concrete ETag value, the condition succeeds when the file
   * exists with a different ETag. A file whose ETag equals this value
   * returns `OPENDAL_CONDITION_NOT_MATCH`; a missing file
   * returns `OPENDAL_NOT_FOUND`. Only concrete ETag values
   * are portable; a wildcard such as `"*"` has no portable meaning here.
   *
   * The operation returns `OPENDAL_UNSUPPORTED` when the
   * service does not advertise
   * `opendal_capability.read_with_if_none_match`.
   *
   * NULL means unset. A non-NULL value must point to a readable, nul-terminated
   * UTF-8 string. `opendal_reader_options_set_if_none_match()` stores this pointer
   * without copying the string, and `opendal_reader_options_free()` does not free
   * it, so the string must stay valid until the function that takes these options
   * returns.
   */
  const char *if_none_match;
  /**
   * Whether `if_modified_since` has been set.
   */
  bool has_if_modified_since;
  /**
   * Read only when the file was modified after this timestamp.
   *
   * The condition succeeds when the file exists and was modified after
   * this time. A file not modified since this time returns
   * `OPENDAL_CONDITION_NOT_MATCH`; a missing file returns
   * `OPENDAL_NOT_FOUND`.
   *
   * The operation returns `OPENDAL_UNSUPPORTED` when the
   * service does not advertise
   * `opendal_capability.read_with_if_modified_since`.
   *
   * Milliseconds since the Unix epoch. `has_if_modified_since` controls whether this
   * value applies. When it applies, a value out of range fails the operation with
   * `OPENDAL_CONFIG_INVALID`.
   */
  int64_t if_modified_since;
  /**
   * Whether `if_unmodified_since` has been set.
   */
  bool has_if_unmodified_since;
  /**
   * Read only when the file was not modified after this timestamp.
   *
   * The condition succeeds when the file exists and was not modified
   * after this time. A file modified after this time returns
   * `OPENDAL_CONDITION_NOT_MATCH`; a missing file returns
   * `OPENDAL_NOT_FOUND`.
   *
   * The operation returns `OPENDAL_UNSUPPORTED` when the
   * service does not advertise
   * `opendal_capability.read_with_if_unmodified_since`.
   *
   * Milliseconds since the Unix epoch. `has_if_unmodified_since` controls whether
   * this value applies. When it applies, a value out of range fails the operation
   * with `OPENDAL_CONFIG_INVALID`.
   */
  int64_t if_unmodified_since;
  /**
   * Whether `content_length_hint` has been set.
   */
  bool has_content_length_hint;
  /**
   * Known content length of the object.
   *
   * This is an execution hint that allows OpenDAL to avoid extra metadata
   * requests while planning reads. It must not be used as an object identity
   * or consistency condition.
   *
   * `has_content_length_hint` controls whether this value applies.
   */
  uint64_t content_length_hint;
  /**
   * Set `concurrent` for the operation.
   *
   * OpenDAL reads a file without concurrency by default. This is not efficient for cases when users
   * read large chunks of data. By setting `concurrent` together with `chunk`, opendal will read
   * files concurrently on supported storage services.
   *
   * By setting `concurrent`, opendal will fetch chunks concurrently with
   * the given chunk size. Without `chunk`, a reader from
   * `opendal_operator_reader_with()` does not read concurrently.
   * `0` has the same behavior as `1`.
   *
   * `0` is the default.
   */
  uintptr_t concurrent;
  /**
   * Whether `chunk` has been set.
   */
  bool has_chunk;
  /**
   * Set `chunk` for the operation.
   *
   * By default, OpenDAL reads each range with a single request instead of in chunks. Users can set
   * chunk based on their own needs.
   * `0` has the same behavior as leaving it unset.
   *
   * `opendal_operator_reader_with()` with a positive `chunk` first stats the file
   * to learn its length, unless `content_length_hint` is set.
   * That stat carries the reader's version and conditions, so each of them
   * also needs its stat capability, such as
   * `opendal_capability.stat_with_if_modified_since` for
   * `if_modified_since`; otherwise `opendal_operator_reader_with()` returns
   * `OPENDAL_UNSUPPORTED`.
   *
   * `has_chunk` controls whether this value applies.
   */
  uintptr_t chunk;
  /**
   * Whether `gap` has been set.
   */
  bool has_gap;
  /**
   * The reader reads the whole file as one range, so `gap`, which merges nearby
   * ranges, has no effect.
   *
   * `has_gap` controls whether this value applies.
   */
  uintptr_t gap;
  /**
   * Controls read-ahead during concurrent range reads.
   *
   * Up to `prefetch` finished reads can each free a slot for another range
   * read before OpenDAL collects their results.
   *
   * The default, `0`, disables these extra slots. Reads already submitted
   * under `concurrent` can still finish and wait to be collected.
   *
   * Serial reads collect each result before starting the next read. Higher
   * values can increase memory use.
   *
   * `0` is the default.
   */
  uintptr_t prefetch;
} opendal_reader_options;

/**
 * \brief The result type returned by opendal's writer operation.
 * \note The opendal_writer owns an async `opendal::Writer` driven on the
 * operator's Tokio runtime handle.
 */
typedef struct opendal_writer {
  /**
   * The pointer to the internal Rust writer state.
   * Only touch this on judging whether it is NULL.
   */
  void *inner;
} opendal_writer;

/**
 * \brief Options for delete operations.
 *
 * C exposes only `version` and `recursive`, and neither is a condition, so the
 * conditions below cannot be used from C yet. Selecting a version with `version`
 * fails with `OPENDAL_UNSUPPORTED` when `opendal_capability.delete_with_version`
 * is false, even if the path is missing.
 *
 * Each condition checks the file currently stored at the delete path, and
 * every condition must hold for the delete to proceed:
 *
 * - A false condition fails the delete with
 *   `OPENDAL_CONDITION_NOT_MATCH`.
 * - A condition the service does not advertise through its capability fails
 *   the delete with `OPENDAL_UNSUPPORTED`; OpenDAL never
 *   silently drops a condition. A service that cannot preserve a
 *   combination of conditions also returns `OPENDAL_UNSUPPORTED`.
 * - A service-side conflict unrelated to these conditions surfaces as
 *   `OPENDAL_CONFLICT`.
 *
 * With valid, supported options, deleting a missing file remains a
 * successful no-op once every condition holds.
 *
 * See the conditional operation specification
 * for the complete cross-operation contract.
 *
 * Use `opendal_delete_options_new()` to construct and `opendal_delete_options_free()` to free.
 *
 * A caller that declares the struct itself must initialize every member, for
 * example with `opendal_delete_options opts = {0};`, because a function that takes
 * these options reads every member.
 *
 * @see opendal_operator_delete_with
 * @see opendal_delete_options_new
 * @see opendal_delete_options_free
 * @see opendal_delete_options_set_version
 * @see opendal_delete_options_set_recursive
 */
typedef struct opendal_delete_options {
  /**
   * Delete the given version of the file instead of the current one.
   *
   * This selects which stored version the delete removes; it is not a
   * condition on the file.
   *
   * Check `opendal_capability.delete_with_version` before using this
   * option.
   *
   * NULL means unset. `opendal_delete_options_set_version()` stores a copy of the
   * string, and `opendal_delete_options_free()` frees it.
   */
  char *version;
  /**
   * Whether to delete the target recursively.
   *
   * The default, `false`, deletes a single object. With `true`, a trailing
   * slash (for example, `"a/"`) scopes deletion to a directory and its
   * descendants across services. Prefix matching for paths without a
   * trailing slash is service-specific. On prefix-based services such as
   * `memory`, `"a"` also matches entries under `"ab/"`.
   *
   * With `true`, the operation returns `OPENDAL_UNSUPPORTED`
   * when the service does not advertise
   * `opendal_capability.delete_with_recursive`.
   */
  bool recursive;
} opendal_delete_options;

/**
 * \brief Options for stat operations.
 *
 * Each condition checks the file being observed, and every condition must
 * hold for the stat to return metadata. With valid, supported options, stat
 * returns `OPENDAL_NOT_FOUND` for a missing file. An existing
 * file that fails a condition returns
 * `OPENDAL_CONDITION_NOT_MATCH`, and a condition the service does
 * not advertise through its capability returns
 * `OPENDAL_UNSUPPORTED`; OpenDAL never silently drops a
 * condition.
 *
 * See the conditional operation specification
 * for the complete cross-operation contract.
 *
 * Use `opendal_stat_options_new()` to construct and `opendal_stat_options_free()` to free.
 *
 * A caller that declares the struct itself must initialize every member, for
 * example with `opendal_stat_options opts = {0};`, because a function that takes
 * these options reads every member, also one whose `has_*` member is false.
 *
 * @see opendal_operator_stat_with
 * @see opendal_stat_options_new
 * @see opendal_stat_options_free
 * @see opendal_stat_options_set_version
 * @see opendal_stat_options_set_if_match
 * @see opendal_stat_options_set_if_none_match
 * @see opendal_stat_options_set_if_modified_since
 * @see opendal_stat_options_set_if_unmodified_since
 * @see opendal_stat_options_set_override_content_type
 * @see opendal_stat_options_set_override_cache_control
 * @see opendal_stat_options_set_override_content_disposition
 */
typedef struct opendal_stat_options {
  /**
   * Stat the given version of the file instead of the current one.
   *
   * This selects which stored version the stat describes; it is not a
   * condition on the file. A version that does not exist returns
   * `OPENDAL_NOT_FOUND`.
   *
   * Check `opendal_capability.stat_with_version` before using this
   * option.
   *
   * NULL means unset. A non-NULL value must point to a readable, nul-terminated
   * UTF-8 string. `opendal_stat_options_set_version()` stores this pointer without
   * copying the string, and `opendal_stat_options_free()` does not free it, so the
   * string must stay valid until the function that takes these options returns.
   */
  const char *version;
  /**
   * Stat only when the file has this exact ETag.
   *
   * The condition succeeds when the file exists and its ETag equals this
   * value. A file with a different ETag returns
   * `OPENDAL_CONDITION_NOT_MATCH`; a missing file returns
   * `OPENDAL_NOT_FOUND`. Only concrete ETag values are
   * portable; a wildcard such as `"*"` has no portable meaning here.
   *
   * The operation returns `OPENDAL_UNSUPPORTED` when the
   * service does not advertise `opendal_capability.stat_with_if_match`.
   *
   * NULL means unset. A non-NULL value must point to a readable, nul-terminated
   * UTF-8 string. `opendal_stat_options_set_if_match()` stores this pointer without
   * copying the string, and `opendal_stat_options_free()` does not free it, so the
   * string must stay valid until the function that takes these options returns.
   */
  const char *if_match;
  /**
   * Stat only when the file does not have this ETag.
   *
   * With a concrete ETag value, the condition succeeds when the file
   * exists with a different ETag. A file whose ETag equals this value
   * returns `OPENDAL_CONDITION_NOT_MATCH`; a missing file
   * returns `OPENDAL_NOT_FOUND`. Only concrete ETag values
   * are portable; a wildcard such as `"*"` has no portable meaning here.
   *
   * The operation returns `OPENDAL_UNSUPPORTED` when the
   * service does not advertise
   * `opendal_capability.stat_with_if_none_match`.
   *
   * NULL means unset. A non-NULL value must point to a readable, nul-terminated
   * UTF-8 string. `opendal_stat_options_set_if_none_match()` stores this pointer
   * without copying the string, and `opendal_stat_options_free()` does not free it,
   * so the string must stay valid until the function that takes these options
   * returns.
   */
  const char *if_none_match;
  /**
   * Whether `if_modified_since` has been set.
   */
  bool has_if_modified_since;
  /**
   * Stat only when the file was modified after this timestamp.
   *
   * The condition succeeds when the file exists and was modified after
   * this time. A file not modified since this time returns
   * `OPENDAL_CONDITION_NOT_MATCH`; a missing file returns
   * `OPENDAL_NOT_FOUND`.
   *
   * The operation returns `OPENDAL_UNSUPPORTED` when the
   * service does not advertise
   * `opendal_capability.stat_with_if_modified_since`.
   *
   * Milliseconds since the Unix epoch. `has_if_modified_since` controls whether this
   * value applies. When it applies, a value out of range fails the operation with
   * `OPENDAL_CONFIG_INVALID`.
   */
  int64_t if_modified_since;
  /**
   * Whether `if_unmodified_since` has been set.
   */
  bool has_if_unmodified_since;
  /**
   * Stat only when the file was not modified after this timestamp.
   *
   * The condition succeeds when the file exists and was not modified
   * after this time. A file modified after this time returns
   * `OPENDAL_CONDITION_NOT_MATCH`; a missing file returns
   * `OPENDAL_NOT_FOUND`.
   *
   * The operation returns `OPENDAL_UNSUPPORTED` when the
   * service does not advertise
   * `opendal_capability.stat_with_if_unmodified_since`.
   *
   * Milliseconds since the Unix epoch. `has_if_unmodified_since` controls whether
   * this value applies. When it applies, a value out of range fails the operation
   * with `OPENDAL_CONFIG_INVALID`.
   */
  int64_t if_unmodified_since;
  /**
   * Request a `content-type` response header override from services that
   * support it, including for presigned stat requests.
   *
   * NULL means unset. A non-NULL value must point to a readable, nul-terminated
   * UTF-8 string. `opendal_stat_options_set_override_content_type()` stores this
   * pointer without copying the string, and `opendal_stat_options_free()` does not
   * free it, so the string must stay valid until the function that takes these
   * options returns.
   */
  const char *override_content_type;
  /**
   * Request a `cache-control` response header override from services that
   * support it, including for presigned stat requests.
   *
   * NULL means unset. A non-NULL value must point to a readable, nul-terminated
   * UTF-8 string. `opendal_stat_options_set_override_cache_control()` stores this
   * pointer without copying the string, and `opendal_stat_options_free()` does not
   * free it, so the string must stay valid until the function that takes these
   * options returns.
   */
  const char *override_cache_control;
  /**
   * Request a `content-disposition` response header override from services
   * that support it, including for presigned stat requests.
   *
   * NULL means unset. A non-NULL value must point to a readable, nul-terminated
   * UTF-8 string. `opendal_stat_options_set_override_content_disposition()` stores
   * this pointer without copying the string, and `opendal_stat_options_free()` does
   * not free it, so the string must stay valid until the function that takes these
   * options returns.
   */
  const char *override_content_disposition;
} opendal_stat_options;

/**
 * \brief Options for list operations.
 *
 * # Groups
 * - Traversal: `recursive`.
 * - Pagination: `limit`, `start_after`.
 * - Versioning: `versions`, `deleted`.
 *
 * The operation fails with `OPENDAL_UNSUPPORTED` when an option
 * requires a capability that the operator lacks.
 *
 * Use `opendal_list_options_new()` to construct and `opendal_list_options_free()` to free.
 *
 * A caller that declares the struct itself must initialize every member, for
 * example with `opendal_list_options opts = {0};`, because a function that takes
 * these options reads every member.
 *
 * @see opendal_operator_list_with
 * @see opendal_list_options_new
 * @see opendal_list_options_free
 * @see opendal_list_options_set_recursive
 * @see opendal_list_options_set_limit
 * @see opendal_list_options_set_start_after
 * @see opendal_list_options_set_versions
 * @see opendal_list_options_set_deleted
 */
typedef struct opendal_list_options {
  /**
   * Whether to list recursively under the prefix; default `false`.
   *
   * Setting this option to `true` requires the operator's effective
   * `opendal_capability.list_with_recursive` capability.
   */
  bool recursive;
  /**
   * Maximum results per request (backend hint) to control memory and throttling.
   *
   * `0` means unset.
   */
  uintptr_t limit;
  /**
   * Start listing after this key, excluding the key itself.
   *
   * Setting this requires `opendal_capability.list_with_start_after`.
   *
   * NULL means unset. `opendal_list_options_set_start_after()` stores a copy of the
   * string, and `opendal_list_options_free()` frees it.
   */
  char *start_after;
  /**
   * Include object versions; default `false`.
   *
   * Requires `opendal_capability.list_with_versions`.
   */
  bool versions;
  /**
   * Include delete markers; default `false`.
   *
   * Requires `opendal_capability.list_with_deleted`.
   */
  bool deleted;
} opendal_list_options;

/**
 * \brief Options for copy operations.
 *
 * Each condition checks the destination file, never the source, and every
 * condition must hold for the copy to proceed:
 *
 * - A false condition fails the copy with
 *   `OPENDAL_CONDITION_NOT_MATCH`.
 * - A condition the service does not advertise through its capability fails
 *   the copy with `OPENDAL_UNSUPPORTED`; OpenDAL never silently
 *   drops a condition.
 * - A missing source fails the copy with `OPENDAL_NOT_FOUND`;
 *   when a condition error applies at the same time, which error the copy
 *   returns is unspecified.
 * - A service-side conflict unrelated to these conditions surfaces as
 *   `OPENDAL_CONFLICT`.
 *
 * See the conditional operation specification
 * for the complete cross-operation contract.
 *
 * Use `opendal_copy_options_new()` to construct and `opendal_copy_options_free()` to free.
 *
 * A caller that declares the struct itself must initialize every member, for
 * example with `opendal_copy_options opts = {0};`, because a function that takes
 * these options reads every member, also one whose `has_*` member is false.
 *
 * @see opendal_operator_copy_with
 * @see opendal_copy_options_new
 * @see opendal_copy_options_free
 * @see opendal_copy_options_set_if_not_exists
 * @see opendal_copy_options_set_if_match
 * @see opendal_copy_options_set_source_version
 * @see opendal_copy_options_set_source_content_length_hint
 * @see opendal_copy_options_set_concurrent
 * @see opendal_copy_options_set_chunk
 */
typedef struct opendal_copy_options {
  /**
   * Copy only when no file exists at the destination path.
   *
   * The condition succeeds when the destination path is empty, so the
   * copy creates the destination file. An existing destination file fails
   * the copy with `OPENDAL_CONDITION_NOT_MATCH`.
   *
   * The operation returns `OPENDAL_UNSUPPORTED` when the
   * service does not advertise
   * `opendal_capability.copy_with_if_not_exists`.
   */
  bool if_not_exists;
  /**
   * Copy only when the destination file has this exact ETag.
   *
   * The condition succeeds when the destination file exists and its ETag
   * equals this value. A destination file with a different ETag, or a
   * missing destination file, fails the copy with
   * `OPENDAL_CONDITION_NOT_MATCH`. Only concrete ETag values
   * are portable; a wildcard such as `"*"` has no portable meaning here.
   *
   * The operation returns `OPENDAL_UNSUPPORTED` when the
   * service does not advertise `opendal_capability.copy_with_if_match`.
   *
   * NULL means unset. A non-NULL value must point to a readable, nul-terminated
   * UTF-8 string. `opendal_copy_options_set_if_match()` stores this pointer without
   * copying the string, and `opendal_copy_options_free()` does not free it, so the
   * string must stay valid until the function that takes these options returns.
   */
  const char *if_match;
  /**
   * Copy from a specific source file version.
   *
   * This selects which stored version of the source the copy reads; it is
   * not a condition on the destination file. Destination behavior follows
   * normal copy semantics.
   *
   * Check `opendal_capability.copy_with_source_version` before using
   * this option.
   *
   * NULL means unset. A non-NULL value must point to a readable, nul-terminated
   * UTF-8 string. `opendal_copy_options_set_source_version()` stores this pointer
   * without copying the string, and `opendal_copy_options_free()` does not free it,
   * so the string must stay valid until the function that takes these options
   * returns.
   */
  const char *source_version;
  /**
   * Whether `source_content_length_hint` has been set.
   */
  bool has_source_content_length_hint;
  /**
   * Asserted complete content length of the source object.
   *
   * OpenDAL may trust this value without reading source metadata. It can use
   * the value to plan copied ranges. An incorrect value can therefore cause
   * incomplete copy planning or failed requests. For example, on `s3` with `chunk`
   * set, OpenDAL clamps `chunk` to `opendal_capability.copy_multi_min_size` and
   * `opendal_capability.copy_multi_max_size` to determine the effective part size.
   * OpenDAL plans multipart ranges from the hint when it is at least that size.
   * With a hint below the source length, the multipart copy can succeed with
   * only that many bytes at the destination. A hint above the source length
   * fails the multipart copy. With a hint below the effective part size, `s3`
   * attempts a whole-object copy in one request. The `fs` service ignores the hint.
   *
   * This option does not pin the source object or protect the copy from a
   * concurrent source change. Set it only when the caller can guarantee that
   * the value describes the object that the service will copy, for example by
   * selecting an immutable `source_version`. Otherwise omit it if the
   * source can change.
   *
   * `has_source_content_length_hint` controls whether this value applies.
   */
  uint64_t source_content_length_hint;
  /**
   * Sets concurrent copy operations for `opendal_operator_copy_with()` and for
   * the copier from `opendal_operator_copier_with()`.
   *
   * This is a best-effort execution option. Services that cannot split copy
   * into concurrent server-side tasks can ignore it. `0` has the same
   * behavior as `1`.
   *
   * `0` is the default.
   */
  uintptr_t concurrent;
  /**
   * Whether `chunk` has been set.
   */
  bool has_chunk;
  /**
   * Sets chunk size for segmented copy operations.
   *
   * ### Capability
   *
   * Check `opendal_capability.copy_can_multi`,
   * `opendal_capability.copy_multi_min_size` and
   * `opendal_capability.copy_multi_max_size` before using this feature.
   *
   * This is a best-effort execution option. Services that support
   * server-side segmented copy can use it as the target size for each copy
   * step. Services that cannot split copy operations can ignore it.
   * `0` has the same behavior as leaving it unset.
   *
   * `has_chunk` controls whether this value applies.
   */
  uintptr_t chunk;
} opendal_copy_options;

/**
 * \brief opendal_copier completes a long-running copy operation to
 * completion in a blocking manner. opendal_copier repeatedly calls a
 * copy operation until completion.
 *
 * Internally, each copy step performs a unit of work and reports progress.
 * When copy completes, `has_next` returns false.
 *
 * A "step" is one backend-defined unit of work. For backends that copy in
 * multiple requests (e.g. multipart copy), one step typically copies one chunk;
 * for backends that only support single-request copy, the entire copy happens
 * in a single step. The reported byte count is best-effort: a step may report
 * 0 bytes when the backend advances its state without a reliable byte delta.
 *
 * Users can construct a copier by `opendal_operator_copier`,
 * `opendal_operator_copier_with`, or `opendal_operator_copier_with_cancel`.
 *
 * @see opendal_operator_copier()
 * @see opendal_copier_next()
 */
typedef struct opendal_copier {
  /**
   * The pointer to the internal Rust copier state.
   * Only used to check whether the copier is NULL.
   */
  void *inner;
} opendal_copier;

/**
 * \brief opendal_deleter removes many paths from storage.
 *
 * Uses batch deletion when the service supports it. Submitting paths can
 * delete them immediately or trigger a batch. Call `opendal_deleter_flush` to
 * wait for any pending deletions to complete.
 *
 * The handle stays usable after a flush. On a batch flush failure, pending
 * paths remain queued for another flush.
 *
 * Construct a deleter with `opendal_operator_deleter` and release it with
 * `opendal_deleter_free`. Calls using the same handle must not overlap.
 *
 * @see opendal_operator_deleter()
 * @see opendal_deleter_delete()
 * @see opendal_deleter_delete_many()
 * @see opendal_deleter_delete_with()
 * @see opendal_deleter_flush()
 */
typedef struct opendal_deleter {
  /**
   * The pointer to the internal Rust deleter state.
   * Only used to check whether the deleter is NULL.
   */
  void *inner;
} opendal_deleter;

/**
 * \brief Metadata for **operator**, users can use this metadata to get information
 * of operator.
 */
typedef struct opendal_operator_info {
  /**
   * The pointer to the opendal::OperatorInfo in the Rust code.
   * Only touch this on judging whether it is NULL.
   */
  void *inner;
} opendal_operator_info;

/**
 * \brief Capability is used to describe what operations are supported
 * by current Operator.
 *
 * Size limit fields are zero when the operator does not define a limit.
 *
 * These flags describe the underlying OpenDAL operator. A flag can be true even
 * when the C binding does not expose the matching function (for example,
 * `restore`).
 */
typedef struct opendal_capability {
  /**
   * Indicates if the operator supports metadata retrieval operations.
   */
  bool stat;
  /**
   * Indicates if conditional stat operations using If-Match are supported.
   */
  bool stat_with_if_match;
  /**
   * Indicates if conditional stat operations using If-None-Match are supported.
   */
  bool stat_with_if_none_match;
  /**
   * Indicates if conditional stat operations using If-Modified-Since are supported.
   */
  bool stat_with_if_modified_since;
  /**
   * Indicates if conditional stat operations using If-Unmodified-Since are supported.
   */
  bool stat_with_if_unmodified_since;
  /**
   * Indicates if Cache-Control header override is supported during stat operations.
   */
  bool stat_with_override_cache_control;
  /**
   * Indicates if Content-Disposition header override is supported during stat operations.
   */
  bool stat_with_override_content_disposition;
  /**
   * Indicates if Content-Type header override is supported during stat operations.
   */
  bool stat_with_override_content_type;
  /**
   * Indicates if versions stat operations are supported.
   */
  bool stat_with_version;
  /**
   * Indicates if the operator supports read operations.
   */
  bool read;
  /**
   * Indicates if conditional read operations using If-Match are supported.
   */
  bool read_with_if_match;
  /**
   * Indicates if conditional read operations using If-None-Match are supported.
   */
  bool read_with_if_none_match;
  /**
   * Indicates if Cache-Control header override is supported during read operations.
   */
  bool read_with_override_cache_control;
  /**
   * Indicates if Content-Disposition header override is supported during read operations.
   */
  bool read_with_override_content_disposition;
  /**
   * Indicates if Content-Type header override is supported during read operations.
   */
  bool read_with_override_content_type;
  /**
   * Indicates if conditional read operations using If-Modified-Since are supported.
   */
  bool read_with_if_modified_since;
  /**
   * Indicates if conditional read operations using If-Unmodified-Since are supported.
   */
  bool read_with_if_unmodified_since;
  /**
   * Indicates if versions read operations are supported.
   */
  bool read_with_version;
  /**
   * Indicates if the operator supports write operations.
   */
  bool write;
  /**
   * Indicates if multiple write operations can be performed on the same object.
   */
  bool write_can_multi;
  /**
   * Indicates if writing empty content is supported.
   */
  bool write_can_empty;
  /**
   * Indicates if append operations are supported.
   */
  bool write_can_append;
  /**
   * Indicates if Content-Type can be specified during write operations.
   */
  bool write_with_content_type;
  /**
   * Indicates if Content-Disposition can be specified during write operations.
   */
  bool write_with_content_disposition;
  /**
   * Indicates if Content-Encoding can be specified during write operations.
   */
  bool write_with_content_encoding;
  /**
   * Indicates if Cache-Control can be specified during write operations.
   */
  bool write_with_cache_control;
  /**
   * Indicates if conditional write operations using If-Match are supported.
   */
  bool write_with_if_match;
  /**
   * Indicates if conditional write operations using If-None-Match are supported.
   */
  bool write_with_if_none_match;
  /**
   * Indicates if write operations can be conditional on object non-existence.
   */
  bool write_with_if_not_exists;
  /**
   * Indicates if custom user metadata can be attached during write operations.
   */
  bool write_with_user_metadata;
  /**
   * Maximum size supported for multipart uploads. For example, AWS S3 supports up to 5GiB per part in multipart uploads.
   *
   * If it is not set, this will be zero.
   */
  uintptr_t write_multi_max_size;
  /**
   * Minimum size required for multipart uploads (except for the last part). For example, AWS S3 requires at least 5MiB per part.
   *
   * If it is not set, this will be zero.
   */
  uintptr_t write_multi_min_size;
  /**
   * Maximum total size supported for write operations. For example, Cloudflare D1 has a 1MB total size limit.
   *
   * If it is not set, this will be zero.
   */
  uintptr_t write_total_max_size;
  /**
   * Indicates if directory creation is supported.
   */
  bool create_dir;
  /**
   * Indicates if delete operations are supported.
   */
  bool delete_;
  /**
   * Indicates if versions delete operations are supported.
   */
  bool delete_with_version;
  /**
   * Indicates if recursive delete operations are supported.
   */
  bool delete_with_recursive;
  /**
   * Indicates if copy operations are supported.
   */
  bool copy;
  /**
   * Indicates if conditional copy operations with if-not-exists are supported.
   */
  bool copy_with_if_not_exists;
  /**
   * Indicates if conditional copy operations with if-match are supported.
   */
  bool copy_with_if_match;
  /**
   * Indicates if copy operations from a specific source version are supported.
   */
  bool copy_with_source_version;
  /**
   * Indicates if copy operations can be split into multiple server-side tasks.
   */
  bool copy_can_multi;
  /**
   * Maximum size supported for segmented copy tasks.
   *
   * If it is not set, this will be zero.
   */
  uintptr_t copy_multi_max_size;
  /**
   * Minimum size required for segmented copy tasks.
   *
   * If it is not set, this will be zero.
   */
  uintptr_t copy_multi_min_size;
  /**
   * Indicates if rename operations are supported.
   */
  bool rename;
  /**
   * Indicates if list operations are supported.
   */
  bool list;
  /**
   * Indicates if list operations support result limiting.
   */
  bool list_with_limit;
  /**
   * Indicates if list operations support continuation from a specific point.
   */
  bool list_with_start_after;
  /**
   * Indicates if recursive listing is supported.
   */
  bool list_with_recursive;
  /**
   * Indicates if listing with versions included is supported.
   */
  bool list_with_versions;
  /**
   * Indicates if listing with deleted files included is supported.
   */
  bool list_with_deleted;
  /**
   * Indicates if presigned URL generation is supported.
   */
  bool presign;
  /**
   * Indicates if presigned URLs for read operations are supported.
   */
  bool presign_read;
  /**
   * Indicates if presigned URLs for stat operations are supported.
   */
  bool presign_stat;
  /**
   * Indicates if presigned URLs for write operations are supported.
   */
  bool presign_write;
  /**
   * Indicates if presigned URLs for delete operations are supported.
   */
  bool presign_delete;
  /**
   * Indicate if the operator supports shared access.
   */
  bool shared;
  /**
   * Indicates if conditional stat operations using version match are supported.
   */
  bool stat_with_if_version_match;
  /**
   * Indicates if conditional stat operations using version non-match are supported.
   */
  bool stat_with_if_version_not_match;
  /**
   * Indicates if conditional read operations using version match are supported.
   */
  bool read_with_if_version_match;
  /**
   * Indicates if conditional read operations using version non-match are supported.
   */
  bool read_with_if_version_not_match;
  /**
   * Indicates if suffix read operations are supported.
   */
  bool read_with_suffix;
  /**
   * Indicates if the operator supports requesting stored full-file checksum metadata. Stat and read responses may include that metadata when requested.
   */
  bool read_with_checksum;
  /**
   * Indicates if an open, non-append writer can copy eligible byte ranges from existing objects without transferring the copied bytes through the client. Whole-object copy is a separate capability.
   */
  bool write_can_copy_from;
  /**
   * Indicates if a write can store Content-Language and a subsequent stat can retrieve it.
   */
  bool write_with_content_language;
  /**
   * Indicates if conditional write operations using version match are supported.
   */
  bool write_with_if_version_match;
  /**
   * Indicates if conditional write operations using version non-match are supported.
   */
  bool write_with_if_version_not_match;
  /**
   * Indicates if writes can set a lifetime for the new file.
   */
  bool write_with_expires;
  /**
   * Indicates if non-append writes support native verification with a checksum algorithm selected by the service. Verification may cover only individual upload requests, parts, or blocks. Support for caller-selected algorithms and full-object verification depends on the service and write mode. OpenDAL rejects unsupported explicit checksum requests before performing I/O.
   */
  bool write_with_checksum;
  /**
   * Indicates if conditional delete operations using If-Match are supported.
   */
  bool delete_with_if_match;
  /**
   * Indicates if conditional delete operations using If-None-Match are supported.
   */
  bool delete_with_if_none_match;
  /**
   * Indicates if conditional delete operations using version match are supported.
   */
  bool delete_with_if_version_match;
  /**
   * Indicates if conditional delete operations using version non-match are supported.
   */
  bool delete_with_if_version_not_match;
  /**
   * Maximum size supported for single delete operations.
   *
   * If it is not set, this will be zero.
   */
  uintptr_t delete_max_size;
  /**
   * Indicates if conditional copy operations with if-none-match are supported.
   */
  bool copy_with_if_none_match;
  /**
   * Indicates if conditional copy operations using version match are supported.
   */
  bool copy_with_if_version_match;
  /**
   * Indicates if conditional copy operations using version non-match are supported.
   */
  bool copy_with_if_version_not_match;
  /**
   * Indicates if copy operations can replace the destination's user metadata.
   */
  bool copy_with_user_metadata;
  /**
   * Indicates if copy operations can replace the destination's Content-Type.
   */
  bool copy_with_content_type;
  /**
   * Indicates if copy operations can replace the destination's Content-Language.
   */
  bool copy_with_content_language;
  /**
   * Indicates if the operator supports composing complete source objects.
   */
  bool compose;
  /**
   * Indicates if Content-Type can be specified during composition.
   */
  bool compose_with_content_type;
  /**
   * Indicates if Content-Disposition can be specified during composition.
   */
  bool compose_with_content_disposition;
  /**
   * Indicates if Content-Encoding can be specified during composition.
   */
  bool compose_with_content_encoding;
  /**
   * Indicates if Cache-Control can be specified during composition.
   */
  bool compose_with_cache_control;
  /**
   * Indicates if custom user metadata can be attached during composition.
   */
  bool compose_with_user_metadata;
  /**
   * Indicates if composition supports a destination ETag match condition.
   */
  bool compose_with_if_match;
  /**
   * Indicates if composition supports a destination ETag non-match condition.
   */
  bool compose_with_if_none_match;
  /**
   * Indicates if composition supports a destination version match condition.
   */
  bool compose_with_if_version_match;
  /**
   * Indicates if composition supports a destination version non-match condition.
   */
  bool compose_with_if_version_not_match;
  /**
   * Indicates if composition can require a missing destination.
   */
  bool compose_with_if_not_exists;
  /**
   * Indicates if composition can select a specific source version.
   */
  bool compose_with_source_version;
  /**
   * Indicates if composition supports a source ETag match condition.
   */
  bool compose_with_source_if_match;
  /**
   * Indicates if restore operations are supported.
   */
  bool restore;
  /**
   * Indicates if restoring a specific version is supported.
   */
  bool restore_with_version;
  /**
   * Indicates if conditional restore operations using if-not-exists are supported.
   */
  bool restore_with_if_not_exists;
  /**
   * Indicates if conditional rename operations with if-not-exists are supported.
   */
  bool rename_with_if_not_exists;
  /**
   * Indicates if listing with a glob pattern is supported by this service stack.
   */
  bool list_with_glob;
} opendal_capability;

/**
 * \brief The underlying presigned request, which contains the HTTP method, URI, and headers.
 * This is an opaque struct, please use the accessor functions to get the fields.
 */
typedef struct opendal_presigned_request {
  struct opendal_presigned_request_inner *inner;
} opendal_presigned_request;

/**
 * \brief The key-value pair for the headers of the presigned request.
 */
typedef struct opendal_http_header_pair {
  /**
   * The key of the header.
   */
  const char *key;
  /**
   * The value of the header.
   */
  const char *value;
} opendal_http_header_pair;

#ifdef __cplusplus
extern "C" {
#endif // __cplusplus

/**
 * Returns the C ABI version. This value changes on incompatible changes to the
 * C ABI, including changes to exported struct layouts.
 */
uint32_t opendal_c_abi_version(void);

/**
 * Returns the size in bytes of the library's `opendal_capability` struct.
 */
uintptr_t opendal_c_capability_size(void);

/**
 * Returns the compiled OpenDAL core version as a NUL-terminated string.
 *
 * The library owns the read-only string. It remains valid while the library
 * is loaded.
 */
const char *opendal_c_version(void);

/**
 * \brief Allocate a new uncancelled `opendal_cancel_token`.
 *
 * Free the returned token with `opendal_cancel_token_free()` once no
 * operations are using it.
 */
struct opendal_cancel_token *opendal_cancel_token_new(void);

/**
 * \brief Signal cancellation on `token`.
 *
 * Safe to call from any thread while operations are in flight, safe to call
 * multiple times, and a no-op when `token` is NULL.
 */
void opendal_cancel_token_cancel(const struct opendal_cancel_token *token);

/**
 * \brief Return whether `token` has been cancelled.
 *
 * Returns `false` when `token` is NULL.
 */
bool opendal_cancel_token_is_cancelled(const struct opendal_cancel_token *token);

/**
 * \brief Free the heap memory used by `opendal_cancel_token`.
 *
 * Safe to call on NULL. Must only be called after every operation that
 * received `token` has returned.
 */
void opendal_cancel_token_free(struct opendal_cancel_token *token);

/**
 * \brief Frees the opendal_error, ok to call on NULL
 */
void opendal_error_free(struct opendal_error *ptr);

/**
 * \brief Return the next object to be listed.
 *
 * Lister is an iterator of the objects under its path, this method is the same as
 * calling next() on the iterator.
 *
 * On success, writes the next entry pointer (or NULL when listing is exhausted)
 * to `*entry` and returns NULL. On failure, writes NULL to `*entry` and returns
 * a newly allocated error that must be freed with `opendal_error_free()`.
 *
 * For examples, please see the comment section of opendal_operator_list()
 * @see opendal_operator_list()
 */
struct opendal_error *opendal_lister_next(struct opendal_lister *self,
                                          struct opendal_entry **entry);

/**
 * \brief Return the next object to be listed, supporting cancellation via `cancel`.
 *
 * Pass NULL for `cancel` to run without cancellation. On success, writes the next
 * entry pointer (or NULL when listing is exhausted) to `*entry` and returns NULL.
 * On cancellation or failure, writes NULL to `*entry` and returns an `opendal_error *`
 * (`OPENDAL_CANCELLED` on cancellation).
 */
struct opendal_error *opendal_lister_next_with_cancel(struct opendal_lister *self,
                                                      const struct opendal_cancel_token *cancel,
                                                      struct opendal_entry **entry);

/**
 * \brief Free the heap-allocated metadata used by opendal_lister
 */
void opendal_lister_free(struct opendal_lister *ptr);

/**
 * \brief Installs one process-global native callback for the library's Rust log facade.
 *
 * The default C operator constructor adds a logging layer that emits
 * operation events through this callback. With
 * `opendal_operator_new_with_layers`, set `layers=logging` in the options to
 * enable operation logging. The callback can also receive records from other
 * Rust components using the same log facade.
 *
 * Returns NULL on success. A null callback or an already installed logger
 * returns OPENDAL_CONFIG_INVALID; free that error with `opendal_error_free`.
 * A registration failure leaves the installed logger and its level unchanged.
 * This function cannot replace or unregister a logger.
 *
 * # Safety
 *
 * A non-null callback must satisfy the lifetime and concurrency requirements
 * documented on `opendal_log_callback`.
 */
struct opendal_error *opendal_logging_init(opendal_log_callback callback);

/**
 * \brief Construct a heap-allocated opendal_operator_layers.
 */
struct opendal_operator_layers *opendal_operator_layers_new(void);

/**
 * \brief Add a retry layer.
 */
void opendal_operator_layers_add_retry(struct opendal_operator_layers *layers,
                                       bool jitter,
                                       float factor,
                                       uint64_t min_delay_ns,
                                       uint64_t max_delay_ns,
                                       uint64_t max_times);

/**
 * \brief Add a timeout layer.
 */
void opendal_operator_layers_add_timeout(struct opendal_operator_layers *layers,
                                         uint64_t timeout_ns,
                                         uint64_t io_timeout_ns);

/**
 * \brief Free the allocated memory used by opendal_operator_layers.
 */
void opendal_operator_layers_free(struct opendal_operator_layers *ptr);

/**
 * \brief Free the heap-allocated metadata used by opendal_metadata
 */
void opendal_metadata_free(struct opendal_metadata *ptr);

/**
 * \brief Return this entry's mode.
 *
 * Returns 0 for unknown, 1 for file, and 2 for dir.
 */
uint8_t opendal_metadata_mode(const struct opendal_metadata *self);

/**
 * \brief Return whether this metadata describes the current object version.
 *
 * Returns 1 for true, 0 for false, and 2 if unknown.
 */
uint8_t opendal_metadata_is_current(const struct opendal_metadata *self);

/**
 * \brief Return whether this metadata describes a deleted object or delete marker.
 */
bool opendal_metadata_is_deleted(const struct opendal_metadata *self);

/**
 * \brief Return this entry's Cache-Control value.
 *
 * \note: The string is on heap, free it with opendal_string_free().
 */
char *opendal_metadata_cache_control(const struct opendal_metadata *self);

/**
 * \brief Return the full content length of this entry.
 */
uint64_t opendal_metadata_content_length(const struct opendal_metadata *self);

/**
 * \brief Return this entry's Content-MD5 value.
 *
 * \note: The string is on heap, free it with opendal_string_free().
 */
char *opendal_metadata_content_md5(const struct opendal_metadata *self);

/**
 * \brief Return this entry's Content-Type value.
 *
 * \note: The string is on heap, free it with opendal_string_free().
 */
char *opendal_metadata_content_type(const struct opendal_metadata *self);

/**
 * \brief Return this entry's Content-Encoding value.
 *
 * \note: The string is on heap, free it with opendal_string_free().
 */
char *opendal_metadata_content_encoding(const struct opendal_metadata *self);

/**
 * \brief Return this entry's Content-Language value, if available.
 *
 * \note: The string is on heap, free it with opendal_string_free().
 */
char *opendal_metadata_content_language(const struct opendal_metadata *self);

/**
 * \brief Return this entry's Last-Modified timestamp.
 *
 * Returns milliseconds since the Unix epoch, or -1 if unknown.
 *
 * # Example
 * ```C
 * // ... previously you wrote "Hello, World!" to path "/testpath"
 * opendal_metadata *meta = NULL;
 * opendal_error *err = opendal_operator_stat(op, "/testpath", &meta);
 * assert(err == NULL);
 *
 * assert(opendal_metadata_last_modified_ms(meta) != -1);
 * ```
 */
int64_t opendal_metadata_last_modified_ms(const struct opendal_metadata *self);

/**
 * \brief Return this entry's service-provided ETag as-is.
 *
 * \note: The string is on heap, free it with opendal_string_free().
 */
char *opendal_metadata_etag(const struct opendal_metadata *self);

/**
 * \brief Return this entry's Content-Disposition value.
 *
 * \note: The string is on heap, free it with opendal_string_free().
 */
char *opendal_metadata_content_disposition(const struct opendal_metadata *self);

/**
 * \brief Return this entry's service-specific version identifier.
 *
 * \note: The string is on heap, free it with opendal_string_free().
 */
char *opendal_metadata_version(const struct opendal_metadata *self);

/**
 * \brief Return the user metadata of the metadata.
 *
 * \note: The returned user metadata is on heap, free it with opendal_metadata_user_metadata_free().
 */
struct opendal_metadata_user_metadata *opendal_metadata_get_user_metadata(const struct opendal_metadata *self);

/**
 * \brief Return whether the path represents a file
 */
bool opendal_metadata_is_file(const struct opendal_metadata *self);

/**
 * \brief Return whether the path represents a directory
 */
bool opendal_metadata_is_dir(const struct opendal_metadata *self);

/**
 * \brief Return the key-value pairs of the user metadata.
 */
const struct opendal_metadata_user_metadata_pair *opendal_metadata_user_metadata_pairs(const struct opendal_metadata_user_metadata *metadata);

/**
 * \brief Return the number of key-value pairs in the user metadata.
 */
uintptr_t opendal_metadata_user_metadata_len(const struct opendal_metadata_user_metadata *metadata);

/**
 * \brief Free the user metadata returned by opendal_metadata_user_metadata.
 */
void opendal_metadata_user_metadata_free(struct opendal_metadata_user_metadata *metadata);

/**
 * \brief Free the heap-allocated operator pointed by opendal_operator.
 *
 * Please only use this for a pointer pointing at a valid opendal_operator.
 * Calling this function on NULL does nothing, but calling this function on pointers
 * of other type will lead to segfault.
 *
 * # Example
 *
 * ```C
 * opendal_operator *op = NULL;
 * opendal_error *err = opendal_operator_new("fs", NULL, &op);
 * // ... use this op, maybe some reads and writes
 *
 * // free this operator
 * opendal_operator_free(op);
 * ```
 */
void opendal_operator_free(const struct opendal_operator *ptr);

/**
 * \brief Construct an operator based on `scheme` and `options`
 *
 * Pass service configuration and any `context.<name>.*`, `layers`, and
 * `layer.<name>.*` options as key-value pairs from trusted sources. The linked
 * library must include the selected service and configured providers.
 *
 * The `layers` option lists layer names from inner to outer, separated by
 * commas. This constructor appends the C binding's default retry and logging
 * layers after the configured layers. In particular, `layers=retry` adds an
 * inner retry layer beneath the default retry layer. Use
 * opendal_operator_new_with_layers() with `layers` set to NULL to use only
 * the configured layers in addition to OpenDAL's core layers.
 *
 * @param scheme the service scheme you want to specify, e.g. "fs", "s3"
 * @param options the pointer to the options for this operator, it could be NULL, which means no
 * option is set
 * @param op output pointer receiving the newly allocated `opendal_operator *` on success, or NULL on failure
 * @see opendal_operator_options
 * @return NULL if construction succeeds, or an `opendal_error *` on failure.
 *
 * # Example
 *
 * Following is an example.
 * ```C
 * // Allocate a new options
 * opendal_operator_options *options = opendal_operator_options_new();
 * // Set the options you need
 * opendal_operator_options_set(options, "root", "/myroot");
 *
 * // Construct the operator based on the options and scheme
 * opendal_operator *op = NULL;
 * opendal_error *err = opendal_operator_new("memory", options, &op);
 *
 * // you could free the options right away since the options is not used afterwards
 * opendal_operator_options_free(options);
 *
 * // ... your operations
 * ```
 *
 * # Safety
 *
 * `scheme` must be a valid nul-terminated C string and `op` must be a valid, aligned,
 * writable pointer.
 */
struct opendal_error *opendal_operator_new(const char *scheme,
                                           const struct opendal_operator_options *options,
                                           struct opendal_operator **op);

/**
 * \brief Construct an operator based on scheme, options, and explicit layers.
 *
 * This constructor uses the same configuration options as
 * opendal_operator_new(). It appends the layers in the C handle in insertion
 * order, after any layers configured in `options`. Pass NULL for the C handle
 * to keep only the configured layers and OpenDAL's core layers.
 *
 * This constructor omits the C binding's default retry and logging layers.
 *
 * @param scheme The service scheme.
 * @param options The configuration options, or NULL to use defaults.
 * @param layers The C layer handle, or NULL to append no explicit layers.
 * @param op Output pointer receiving the newly allocated `opendal_operator *` on success, or NULL on failure.
 * @return NULL if construction succeeds, or an `opendal_error *` on failure.
 *
 * # Safety
 *
 * `scheme` must be a valid nul-terminated C string and `op` must be a valid, aligned,
 * writable pointer.
 */
struct opendal_error *opendal_operator_new_with_layers(const char *scheme,
                                                       const struct opendal_operator_options *options,
                                                       const struct opendal_operator_layers *layers,
                                                       struct opendal_operator **op);

/**
 * \brief Blocking write raw bytes to `path`.
 *
 * Write the `bytes` into the `path` blocking by `op_ptr`.
 * Error is NULL if successful, otherwise it contains the error code and error message.
 *
 * \note It is important to notice that the `bytes` that is passes in will be consumed by this
 *       function. Therefore, you should not use the `bytes` after this function returns.
 *
 * @param op The opendal_operator created previously
 * @param path The designated path you want to write your bytes in
 * @param bytes The opendal_byte typed bytes to be written
 * @see opendal_operator
 * @see opendal_bytes
 * @see opendal_error
 * @return NULL if succeeds, otherwise it contains the error code and error message.
 *
 * # Example
 *
 * Following is an example
 * ```C
 * //...prepare your opendal_operator, named op for example
 *
 * // prepare your data
 * char* data = "Hello, World!";
 * opendal_bytes bytes = opendal_bytes { .data = (uint8_t*)data, .len = 13 };
 *
 * // now you can write!
 * opendal_error *err = opendal_operator_write(op, "/testpath", bytes);
 *
 * // Assert that this succeeds
 * assert(err == NULL);
 * ```
 *
 * # Safety
 *
 * It is **safe** under the cases below
 * * The memory pointed to by `path` must contain a valid nul terminator at the end of
 *   the string.
 * * If `bytes.len` is greater than 0, `bytes.data` must point to at least
 *   `bytes.len` valid bytes. If `bytes.len` is 0, `bytes.data` must be NULL.
 *
 * # Panic
 *
 * * If the `path` points to NULL, this function panics, i.e. exits with information
 */
struct opendal_error *opendal_operator_write(const struct opendal_operator *op,
                                             const char *path,
                                             const struct opendal_bytes *bytes);

/**
 * \brief Blocking write raw bytes to `path` with options.
 *
 * # Safety
 *
 * * If `opts` is not NULL, each non-NULL string member of `*opts` must point to a
 *   readable, nul-terminated C string until this function returns. A non-NULL
 *   `user_metadata` must point to `user_metadata_len` readable pairs, and each non-NULL
 *   key and value in them to a readable, nul-terminated C string, until this function
 *   returns. A string that is not valid UTF-8 makes this function panic. The
 *   `opendal_write_options` string and user metadata setters store the caller's
 *   pointers, not copies.
 */
struct opendal_error *opendal_operator_write_with(const struct opendal_operator *op,
                                                  const char *path,
                                                  const struct opendal_bytes *bytes,
                                                  const struct opendal_write_options *opts);

/**
 * \brief Blocking write raw bytes to `path`, returning the written object's metadata.
 *
 * Like `opendal_operator_write_with`, but on success writes the metadata of the
 * just-written object (e.g. etag, version, last modified) to `*meta` instead of discarding it.
 * A NULL `opts` is treated as the default options, behaving like a plain write.
 *
 * @param op The opendal_operator created previously
 * @param path The designated path where the data will be written
 * @param bytes The data to write
 * @param opts The write options, or NULL to use the defaults
 * @param meta Output pointer receiving the allocated `opendal_metadata *` on success, or NULL on failure
 * @see opendal_operator
 * @see opendal_write_options
 * @return NULL if the operation succeeds, or an `opendal_error *` on failure.
 *
 * \note The returned metadata must be freed with opendal_metadata_free().
 *
 * # Safety
 *
 * It is **safe** under the cases below
 * * The memory pointed to by `path` must contain a valid nul terminator at the end of
 *   the string.
 * * The `bytes` provided has valid byte in the `data` field and the `len` field is set
 *   correctly.
 * * `meta` must be a valid, aligned, writable pointer.
 * * If `opts` is not NULL, each non-NULL string member of `*opts` must point to a
 *   readable, nul-terminated C string until this function returns. A non-NULL
 *   `user_metadata` must point to `user_metadata_len` readable pairs, and each non-NULL
 *   key and value in them to a readable, nul-terminated C string, until this function
 *   returns. A string that is not valid UTF-8 makes this function panic. The
 *   `opendal_write_options` string and user metadata setters store the caller's
 *   pointers, not copies.
 *
 * # Panic
 *
 * * If `path` or `meta` points to NULL, this function panics, i.e. exits with information
 */
struct opendal_error *opendal_operator_write_with_metadata(const struct opendal_operator *op,
                                                           const char *path,
                                                           const struct opendal_bytes *bytes,
                                                           const struct opendal_write_options *opts,
                                                           struct opendal_metadata **meta);

/**
 * \brief Blocking write raw bytes to `path` with options, optional cancellation, and optional metadata output.
 *
 * Pass NULL for `opts` to use defaults, NULL for `cancel` to run without cancellation,
 * and NULL for `meta` to discard the written object's metadata. When `meta` is non-null,
 * `*meta` receives the allocated `opendal_metadata *` on success, or NULL on cancellation
 * or failure.
 *
 * @param op The opendal_operator created previously
 * @param path The designated path where the data will be written
 * @param bytes The data to write
 * @param opts The write options, or NULL to use the defaults
 * @param cancel Optional cancel token, or NULL
 * @param meta Optional output pointer receiving the allocated `opendal_metadata *`, or NULL
 * @return NULL if the operation succeeds, or an `opendal_error *` on cancellation or failure.
 *
 * # Safety
 *
 * * If `opts` is not NULL, each non-NULL string member of `*opts` must point to a
 *   readable, nul-terminated C string until this function returns. A non-NULL
 *   `user_metadata` must point to `user_metadata_len` readable pairs, and each non-NULL
 *   key and value in them to a readable, nul-terminated C string, until this function
 *   returns. A string that is not valid UTF-8 makes this function panic. The
 *   `opendal_write_options` string and user metadata setters store the caller's
 *   pointers, not copies.
 */
struct opendal_error *opendal_operator_write_with_cancel(const struct opendal_operator *op,
                                                         const char *path,
                                                         const struct opendal_bytes *bytes,
                                                         const struct opendal_write_options *opts,
                                                         const struct opendal_cancel_token *cancel,
                                                         struct opendal_metadata **meta);

/**
 * \brief Blocking read the data from `path`.
 *
 * Read the data out from `path` blocking by operator.
 *
 * @param op The opendal_operator created previously
 * @param path The path you want to read the data out
 * @param bytes Output pointer receiving the newly allocated `opendal_bytes` on success, or an empty `opendal_bytes` on failure
 * @see opendal_operator
 * @see opendal_bytes
 * @see opendal_error
 * @return NULL if the read succeeds, or an `opendal_error *` on failure.
 *
 * \note If the read operation succeeds, the buffer inside `*bytes` is newly allocated on heap.
 * After your usage of that, please call opendal_bytes_free() to free the space. If you reuse
 * the same `opendal_bytes` variable for another read call, free any previously owned buffer first.
 *
 * # Example
 *
 * Following is an example
 * ```C
 * // ... you have write "Hello, World!" to path "/testpath"
 *
 * opendal_bytes bytes;
 * opendal_error *err = opendal_operator_read(op, "testpath", &bytes);
 * assert(err == NULL);
 *
 * assert(bytes.len == 13);
 * opendal_bytes_free(&bytes);
 * ```
 *
 * # Safety
 *
 * It is **safe** under the cases below
 * * The memory pointed to by `path` must contain a valid nul terminator at the end of
 *   the string.
 * * `bytes` must point to valid, aligned, writable storage.
 *
 * # Panic
 *
 * * If `path` or `bytes` points to NULL, this function panics, i.e. exits with information
 */
struct opendal_error *opendal_operator_read(const struct opendal_operator *op,
                                            const char *path,
                                            struct opendal_bytes *bytes);

/**
 * \brief Blocking read the data from `path` with options.
 *
 * Read the data out from `path` blocking by operator, using the provided
 * `opendal_read_options` to control the behavior, e.g. range, version, or
 * conditional headers.
 *
 * @param op The opendal_operator created previously
 * @param path The path you want to read the data out
 * @param opts The options for the read operation; pass NULL to use defaults
 * @param bytes Output pointer receiving the newly allocated `opendal_bytes` on success, or an empty `opendal_bytes` on failure
 * @see opendal_operator
 * @see opendal_read_options
 * @see opendal_error
 * @return NULL if the read succeeds, or an `opendal_error *` on failure.
 *
 * \note If the read operation succeeds, the buffer inside `*bytes` is newly allocated on heap.
 * After your usage of that, please call opendal_bytes_free() to free the space. If you reuse
 * the same `opendal_bytes` variable for another read call, free any previously owned buffer first.
 *
 * # Safety
 *
 * It is **safe** under the cases below
 * * The memory pointed to by `path` must contain a valid nul terminator at the end of
 *   the string.
 * * `bytes` must point to valid, aligned, writable storage.
 * * If `opts` is not NULL, each non-NULL string member of `*opts` must point to a
 *   readable, nul-terminated C string until this function returns. A string that is not
 *   valid UTF-8 makes this function panic. The `opendal_read_options` string setters
 *   store the caller's pointer, not a copy.
 *
 * # Panic
 *
 * * If `path` or `bytes` points to NULL, this function panics, i.e. exits with information
 */
struct opendal_error *opendal_operator_read_with(const struct opendal_operator *op,
                                                 const char *path,
                                                 const struct opendal_read_options *opts,
                                                 struct opendal_bytes *bytes);

/**
 * \brief Blocking read the data from `path` with options and optional cancellation.
 *
 * Pass NULL for `opts` to use defaults, and NULL for `cancel` to run without cancellation.
 * On cancellation or failure, writes an empty `opendal_bytes` to `*bytes` and returns an
 * `opendal_error *` (`OPENDAL_CANCELLED` on cancellation).
 *
 * # Safety
 *
 * * If `opts` is not NULL, each non-NULL string member of `*opts` must point to a
 *   readable, nul-terminated C string until this function returns. A string that is not
 *   valid UTF-8 makes this function panic. The `opendal_read_options` string setters
 *   store the caller's pointer, not a copy.
 */
struct opendal_error *opendal_operator_read_with_cancel(const struct opendal_operator *op,
                                                        const char *path,
                                                        const struct opendal_read_options *opts,
                                                        const struct opendal_cancel_token *cancel,
                                                        struct opendal_bytes *bytes);

/**
 * \brief Blocking create a reader for the specified path.
 *
 * @param op The opendal_operator created previously
 * @param path The path you want to read the data out
 * @param reader Output pointer receiving the allocated `opendal_reader *` on success, or NULL on failure
 * @see opendal_operator
 * @see opendal_reader
 * @see opendal_error
 * @return NULL if the operation succeeds, or an `opendal_error *` on failure.
 *
 * # Example
 *
 * Following is an example
 * ```C
 * // ... you have created an operator named op
 *
 * opendal_reader *reader = NULL;
 * opendal_error *err = opendal_operator_reader(op, "/testpath", &reader);
 * assert(err == NULL);
 * ```
 *
 * # Safety
 *
 * It is **safe** under the cases below
 * * The memory pointed to by `path` must contain a valid nul terminator at the end of
 *   the string.
 * * `reader` must be a valid, aligned, writable pointer.
 *
 * # Panic
 *
 * * If `path` or `reader` points to NULL, this function panics, i.e. exits with information
 */
struct opendal_error *opendal_operator_reader(const struct opendal_operator *op,
                                              const char *path,
                                              struct opendal_reader **reader);

/**
 * \brief Blocking create a reader for the specified path with options.
 *
 * This function prepares a reader, applying the conditional, version and
 * concurrency options carried by `opts`. A NULL `opts` is treated as the
 * default options, behaving like `opendal_operator_reader`.
 *
 * @param op The opendal_operator created previously
 * @param path The designated path where the reader will be used
 * @param opts The reader options, or NULL to use the defaults
 * @param reader Output pointer receiving the allocated `opendal_reader *` on success, or NULL on failure
 * @see opendal_operator
 * @see opendal_reader_options
 * @return NULL if the operation succeeds, or an `opendal_error *` on failure.
 *
 * # Safety
 *
 * It is **safe** under the cases below
 * * The memory pointed to by `path` must contain a valid nul terminator at the end of
 *   the string.
 * * `reader` must be a valid, aligned, writable pointer.
 * * If `opts` is not NULL, each non-NULL string member of `*opts` must point to a
 *   readable, nul-terminated C string until this function returns. A string that is not
 *   valid UTF-8 makes this function panic. The `opendal_reader_options` string setters
 *   store the caller's pointer, not a copy.
 *
 * # Panic
 *
 * * If `path` or `reader` points to NULL, this function panics, i.e. exits with information
 */
struct opendal_error *opendal_operator_reader_with(const struct opendal_operator *op,
                                                   const char *path,
                                                   const struct opendal_reader_options *opts,
                                                   struct opendal_reader **reader);

/**
 * \brief Blocking create a reader for the specified path with options and optional cancellation.
 *
 * Pass NULL for `opts` to use defaults, and NULL for `cancel` to run without cancellation.
 * On cancellation or failure, writes NULL to `*reader` and returns an `opendal_error *`
 * (`OPENDAL_CANCELLED` on cancellation).
 *
 * # Safety
 *
 * * If `opts` is not NULL, each non-NULL string member of `*opts` must point to a
 *   readable, nul-terminated C string until this function returns. A string that is not
 *   valid UTF-8 makes this function panic. The `opendal_reader_options` string setters
 *   store the caller's pointer, not a copy.
 */
struct opendal_error *opendal_operator_reader_with_cancel(const struct opendal_operator *op,
                                                          const char *path,
                                                          const struct opendal_reader_options *opts,
                                                          const struct opendal_cancel_token *cancel,
                                                          struct opendal_reader **reader);

/**
 * \brief Blocking create a writer for the specified path.
 *
 * This function prepares a writer that can be used to write data to the specified path
 * using the provided operator.
 *
 * @param op The opendal_operator created previously
 * @param path The designated path where the writer will be used
 * @param writer Output pointer receiving the allocated `opendal_writer *` on success, or NULL on failure
 * @see opendal_operator
 * @see opendal_writer
 * @see opendal_error
 * @return NULL if the operation succeeds, or an `opendal_error *` on failure.
 *
 * # Example
 *
 * Following is an example
 * ```C
 * //...prepare your opendal_operator, named op for example
 *
 * opendal_writer *writer = NULL;
 * opendal_error *err = opendal_operator_writer(op, "/testpath", &writer);
 * assert(err == NULL);
 * // Use the writer to write data...
 * ```
 *
 * # Safety
 *
 * It is **safe** under the cases below
 * * The memory pointed to by `path` must contain a valid nul terminator at the end of
 *   the string.
 * * `writer` must be a valid, aligned, writable pointer.
 *
 * # Panic
 *
 * * If `path` or `writer` points to NULL, this function panics, i.e. exits with information
 */
struct opendal_error *opendal_operator_writer(const struct opendal_operator *op,
                                              const char *path,
                                              struct opendal_writer **writer);

/**
 * \brief Blocking create a writer for the specified path with options.
 *
 * # Safety
 *
 * * If `opts` is not NULL, each non-NULL string member of `*opts` must point to a
 *   readable, nul-terminated C string until this function returns. A non-NULL
 *   `user_metadata` must point to `user_metadata_len` readable pairs, and each non-NULL
 *   key and value in them to a readable, nul-terminated C string, until this function
 *   returns. A string that is not valid UTF-8 makes this function panic. The
 *   `opendal_write_options` string and user metadata setters store the caller's
 *   pointers, not copies.
 *   The returned writer does not read `*opts`, so the caller can free the options,
 *   their strings, and the pairs when this function returns.
 */
struct opendal_error *opendal_operator_writer_with(const struct opendal_operator *op,
                                                   const char *path,
                                                   const struct opendal_write_options *opts,
                                                   struct opendal_writer **writer);

/**
 * \brief Blocking create a writer for the specified path with options and optional cancellation.
 *
 * Pass NULL for `opts` to use defaults, and NULL for `cancel` to run without cancellation.
 * On cancellation or failure, writes NULL to `*writer` and returns an `opendal_error *`
 * (`OPENDAL_CANCELLED` on cancellation).
 *
 * # Safety
 *
 * * If `opts` is not NULL, each non-NULL string member of `*opts` must point to a
 *   readable, nul-terminated C string until this function returns. A non-NULL
 *   `user_metadata` must point to `user_metadata_len` readable pairs, and each non-NULL
 *   key and value in them to a readable, nul-terminated C string, until this function
 *   returns. A string that is not valid UTF-8 makes this function panic. The
 *   `opendal_write_options` string and user metadata setters store the caller's
 *   pointers, not copies.
 *   The returned writer does not read `*opts`, so the caller can free the options,
 *   their strings, and the pairs when this function returns.
 */
struct opendal_error *opendal_operator_writer_with_cancel(const struct opendal_operator *op,
                                                          const char *path,
                                                          const struct opendal_write_options *opts,
                                                          const struct opendal_cancel_token *cancel,
                                                          struct opendal_writer **writer);

/**
 * \brief Blocking delete the object in `path`.
 *
 * Delete the object in `path` blocking by `op_ptr`.
 * Error is NULL if successful, otherwise it contains the error code and error message.
 *
 * @param op The opendal_operator created previously
 * @param path The designated path you want to delete
 * @see opendal_operator
 * @see opendal_error
 * @return NULL if succeeds, otherwise it contains the error code and error message.
 *
 * # Example
 *
 * Following is an example
 * ```C
 * //...prepare your opendal_operator, named op for example
 *
 * // prepare your data
 * char* data = "Hello, World!";
 * opendal_bytes bytes = opendal_bytes { .data = (uint8_t*)data, .len = 13 };
 * opendal_error *error = opendal_operator_write(op, "/testpath", bytes);
 *
 * assert(error == NULL);
 *
 * // now you can delete!
 * opendal_error *error = opendal_operator_delete(op, "/testpath");
 *
 * // Assert that this succeeds
 * assert(error == NULL);
 * ```
 *
 * # Safety
 *
 * It is **safe** under the cases below
 * * The memory pointed to by `path` must contain a valid nul terminator at the end of
 *   the string.
 *
 * # Panic
 *
 * * If the `path` points to NULL, this function panics, i.e. exits with information
 */
struct opendal_error *opendal_operator_delete(const struct opendal_operator *op, const char *path);

/**
 * \brief Blocking delete the object in `path` with options.
 *
 * Delete the object in `path` blocking by `op`, using the provided `opendal_delete_options`.
 * This is similar to `opendal_operator_delete` but allows specifying a version or
 * requesting a recursive delete.
 *
 * @param op The opendal_operator created previously
 * @param path The designated path you want to delete
 * @param opts The options for the delete operation; pass NULL to use defaults
 * @see opendal_delete_options
 * @return NULL if succeeds, otherwise it contains the error code and error message.
 *
 * # Safety
 *
 * * The memory pointed to by `path` must contain a valid nul terminator at the end of
 *   the string.
 * * If `opts` is not NULL, each non-NULL string member of `*opts` must point to a
 *   readable, nul-terminated C string until this function returns. A string that is not
 *   valid UTF-8 makes this function panic. `opendal_delete_options_set_version` stores
 *   a copy of its string, which meets this.
 *
 * # Panic
 *
 * * If the `path` points to NULL, this function panics, i.e. exits with information
 */
struct opendal_error *opendal_operator_delete_with(const struct opendal_operator *op,
                                                   const char *path,
                                                   const struct opendal_delete_options *opts);

/**
 * \brief Blocking delete the object in `path` with options and optional cancellation.
 *
 * Pass NULL for `opts` to use defaults, and NULL for `cancel` to run without cancellation.
 *
 * # Safety
 *
 * * If `opts` is not NULL, each non-NULL string member of `*opts` must point to a
 *   readable, nul-terminated C string until this function returns. A string that is not
 *   valid UTF-8 makes this function panic. `opendal_delete_options_set_version` stores
 *   a copy of its string, which meets this.
 */
struct opendal_error *opendal_operator_delete_with_cancel(const struct opendal_operator *op,
                                                          const char *path,
                                                          const struct opendal_delete_options *opts,
                                                          const struct opendal_cancel_token *cancel);

/**
 * \brief Check whether the path exists.
 *
 * If the operation succeeds, no matter the path exists or not,
 * the error should be a nullptr. Otherwise, the field `is_exist`
 * is filled with false, and the error is set
 *
 * @param op The opendal_operator created previously
 * @param path The path you want to check existence
 * @param is_exist Output pointer receiving whether the path exists, or false on failure
 * @see opendal_operator
 * @see opendal_error
 * @return NULL if the operation succeeds, or an `opendal_error *` on failure.
 *
 * # Example
 *
 * ```C
 * // .. you previously wrote some data to path "/mytest/obj"
 * bool exists = false;
 * opendal_error *err = opendal_operator_is_exist(op, "/mytest/obj", &exists);
 * assert(err == NULL);
 * assert(exists);
 *
 * // but you previously did **not** write any data to path "/yourtest/obj"
 * err = opendal_operator_is_exist(op, "/yourtest/obj", &exists);
 * assert(err == NULL);
 * assert(!exists);
 * ```
 *
 * # Safety
 *
 * It is **safe** under the cases below
 * * The memory pointed to by `path` must contain a valid nul terminator at the end of
 *   the string.
 * * `is_exist` must be a valid, aligned, writable pointer.
 *
 * # Panic
 *
 * * If `path` or `is_exist` points to NULL, this function panics, i.e. exits with information
 */
struct opendal_error *opendal_operator_is_exist(const struct opendal_operator *op,
                                                const char *path,
                                                bool *is_exist);

/**
 * \brief Check whether the path exists.
 *
 * If the operation succeeds, no matter the path exists or not,
 * the error should be a nullptr. Otherwise, the field `exists`
 * is filled with false, and the error is set
 *
 * @param op The opendal_operator created previously
 * @param path The path you want to check existence
 * @param exists Output pointer receiving whether the path exists, or false on failure
 * @see opendal_operator
 * @see opendal_error
 * @return NULL if the operation succeeds, or an `opendal_error *` on failure.
 *
 * # Example
 *
 * ```C
 * // .. you previously wrote some data to path "/mytest/obj"
 * bool exists = false;
 * opendal_error *err = opendal_operator_exists(op, "/mytest/obj", &exists);
 * assert(err == NULL);
 * assert(exists);
 *
 * // but you previously did **not** write any data to path "/yourtest/obj"
 * err = opendal_operator_exists(op, "/yourtest/obj", &exists);
 * assert(err == NULL);
 * assert(!exists);
 * ```
 *
 * # Safety
 *
 * It is **safe** under the cases below
 * * The memory pointed to by `path` must contain a valid nul terminator at the end of
 *   the string.
 * * `exists` must be a valid, aligned, writable pointer.
 *
 * # Panic
 *
 * * If `path` or `exists` points to NULL, this function panics, i.e. exits with information
 */
struct opendal_error *opendal_operator_exists(const struct opendal_operator *op,
                                              const char *path,
                                              bool *exists);

/**
 * \brief Check whether the path exists, supporting optional cancellation via `cancel`.
 *
 * Pass NULL for `cancel` to run without cancellation. On cancellation or failure,
 * writes `false` to `*exists` and returns an `opendal_error *` (`OPENDAL_CANCELLED`
 * on cancellation).
 */
struct opendal_error *opendal_operator_exists_with_cancel(const struct opendal_operator *op,
                                                          const char *path,
                                                          const struct opendal_cancel_token *cancel,
                                                          bool *exists);

/**
 * \brief Stat the path, return its metadata.
 *
 * Error is NULL if successful, otherwise it contains the error code and error message.
 *
 * @param op The opendal_operator created previously
 * @param path The path you want to stat
 * @param meta Output pointer receiving the allocated `opendal_metadata *` on success, or NULL on failure
 * @see opendal_operator
 * @see opendal_metadata
 * @return NULL if the operation succeeds, or an `opendal_error *` on failure.
 *
 * # Example
 *
 * ```C
 * // ... previously you wrote "Hello, World!" to path "/testpath"
 * opendal_metadata *meta = NULL;
 * opendal_error *err = opendal_operator_stat(op, "/testpath", &meta);
 * assert(err == NULL);
 *
 * // ... you could now use your metadata, notice that please only access metadata
 * // using the APIs provided by OpenDAL
 * ```
 *
 * # Safety
 *
 * It is **safe** under the cases below
 * * The memory pointed to by `path` must contain a valid nul terminator at the end of
 *   the string.
 * * `meta` must be a valid, aligned, writable pointer.
 *
 * # Panic
 *
 * * If `path` or `meta` points to NULL, this function panics, i.e. exits with information
 */
struct opendal_error *opendal_operator_stat(const struct opendal_operator *op,
                                            const char *path,
                                            struct opendal_metadata **meta);

/**
 * \brief Blocking stat the object in `path` with options.
 *
 * Stat the object in `path` with the provided `opendal_stat_options`. This is
 * similar to `opendal_operator_stat` but allows passing options such as
 * `version`, `if_match`, `if_none_match`, or response header overrides.
 *
 * @param op The opendal_operator created previously
 * @param path The path you want to stat
 * @param opts The options for the stat operation; pass NULL to use defaults
 * @param meta Output pointer receiving the allocated `opendal_metadata *` on success, or NULL on failure
 * @see opendal_operator
 * @see opendal_stat_options
 * @return NULL if the operation succeeds, or an `opendal_error *` on failure.
 *
 * # Safety
 *
 * * The memory pointed to by `path` must contain a valid nul terminator at the end of
 *   the string.
 * * `meta` must be a valid, aligned, writable pointer.
 * * If `opts` is not NULL, each non-NULL string member of `*opts` must point to a
 *   readable, nul-terminated C string until this function returns. A string that is not
 *   valid UTF-8 makes this function panic. The `opendal_stat_options` string setters
 *   store the caller's pointer, not a copy.
 *
 * # Panic
 *
 * * If `path` or `meta` points to NULL, this function panics, i.e. exits with information
 */
struct opendal_error *opendal_operator_stat_with(const struct opendal_operator *op,
                                                 const char *path,
                                                 const struct opendal_stat_options *opts,
                                                 struct opendal_metadata **meta);

/**
 * \brief Blocking stat the object in `path` with options and optional cancellation.
 *
 * Pass NULL for `opts` to use defaults, and NULL for `cancel` to run without cancellation.
 * On cancellation or failure, writes NULL to `*meta` and returns an `opendal_error *`
 * (`OPENDAL_CANCELLED` on cancellation).
 *
 * # Safety
 *
 * * If `opts` is not NULL, each non-NULL string member of `*opts` must point to a
 *   readable, nul-terminated C string until this function returns. A string that is not
 *   valid UTF-8 makes this function panic. The `opendal_stat_options` string setters
 *   store the caller's pointer, not a copy.
 */
struct opendal_error *opendal_operator_stat_with_cancel(const struct opendal_operator *op,
                                                        const char *path,
                                                        const struct opendal_stat_options *opts,
                                                        const struct opendal_cancel_token *cancel,
                                                        struct opendal_metadata **meta);

/**
 * \brief Blocking list the objects in `path`.
 *
 * List the object in `path` blocking by `op_ptr`, writing the constructed
 * `opendal_lister *` to `*lister`. Users should call opendal_lister_next() on the
 * lister.
 *
 * @param op The opendal_operator created previously
 * @param path The designated path you want to list
 * @param lister Output pointer receiving the allocated `opendal_lister *` on success, or NULL on failure
 * @see opendal_lister
 * @return NULL if the operation succeeds, or an `opendal_error *` on failure.
 *
 * # Example
 *
 * Following is an example
 * ```C
 * // You have written some data into some files path "root/dir1"
 * // Your opendal_operator was called op
 * opendal_lister *lister = NULL;
 * opendal_error *err = opendal_operator_list(op, "root/dir1", &lister);
 * assert(err == NULL);
 *
 * opendal_entry *entry = NULL;
 * while ((err = opendal_lister_next(lister, &entry)) == NULL && entry != NULL) {
 *     char* de_path = opendal_entry_path(entry);
 *     char* de_name = opendal_entry_name(entry);
 *     // ...... your operations
 *     opendal_string_free(de_path);
 *     opendal_string_free(de_name);
 *
 *     // remember to free the entry after you are done using it
 *     opendal_entry_free(entry);
 * }
 * assert(err == NULL);
 *
 * // and remember to free the lister
 * opendal_lister_free(lister);
 * ```
 *
 * # Safety
 *
 * It is **safe** under the cases below
 * * The memory pointed to by `path` must contain a valid nul terminator at the end of
 *   the string.
 * * `lister` must be a valid, aligned, writable pointer.
 *
 * # Panic
 *
 * * If `path` or `lister` points to NULL, this function panics, i.e. exits with information
 */
struct opendal_error *opendal_operator_list(const struct opendal_operator *op,
                                            const char *path,
                                            struct opendal_lister **lister);

/**
 * \brief Blocking list the objects in `path` with options.
 *
 * List the objects in `path` with the provided `opendal_list_options`. This is
 * similar to `opendal_operator_list` but allows passing options such as
 * `recursive` to control the listing behavior.
 *
 * @param op The opendal_operator created previously
 * @param path The designated path you want to list
 * @param opts The options for the list operation; pass NULL to use defaults
 * @param lister Output pointer receiving the allocated `opendal_lister *` on success, or NULL on failure
 * @see opendal_lister
 * @see opendal_list_options
 * @return NULL if the operation succeeds, or an `opendal_error *` on failure.
 *
 * # Safety
 *
 * * The memory pointed to by `path` must contain a valid null terminator at the end of
 *   the string.
 * * `lister` must be a valid, aligned, writable pointer.
 * * If `opts` is not NULL, each non-NULL string member of `*opts` must point to a
 *   readable, nul-terminated C string until this function returns. A string that is not
 *   valid UTF-8 makes this function panic. `opendal_list_options_set_start_after`
 *   stores a copy of its string, which meets this.
 *
 * # Panic
 *
 * * If `path` or `lister` points to NULL, this function panics, i.e. exits with information
 */
struct opendal_error *opendal_operator_list_with(const struct opendal_operator *op,
                                                 const char *path,
                                                 const struct opendal_list_options *opts,
                                                 struct opendal_lister **lister);

/**
 * \brief Blocking list the objects in `path` with options and optional cancellation.
 *
 * Pass NULL for `opts` to use defaults, and NULL for `cancel` to run without cancellation.
 * On cancellation or failure, writes NULL to `*lister` and returns an `opendal_error *`
 * (`OPENDAL_CANCELLED` on cancellation).
 *
 * # Safety
 *
 * * If `opts` is not NULL, each non-NULL string member of `*opts` must point to a
 *   readable, nul-terminated C string until this function returns. A string that is not
 *   valid UTF-8 makes this function panic. `opendal_list_options_set_start_after`
 *   stores a copy of its string, which meets this.
 */
struct opendal_error *opendal_operator_list_with_cancel(const struct opendal_operator *op,
                                                        const char *path,
                                                        const struct opendal_list_options *opts,
                                                        const struct opendal_cancel_token *cancel,
                                                        struct opendal_lister **lister);

/**
 * \brief Blocking create the directory in `path`.
 *
 * Create the directory in `path` blocking by `op_ptr`.
 * Error is NULL if successful, otherwise it contains the error code and error message.
 *
 * @param op The opendal_operator created previously
 * @param path The designated directory you want to create
 * @see opendal_operator
 * @see opendal_error
 * @return NULL if succeeds, otherwise it contains the error code and error message.
 *
 * # Example
 *
 * Following is an example
 * ```C
 * //...prepare your opendal_operator, named op for example
 *
 * // create your directory
 * opendal_error *error = opendal_operator_create_dir(op, "/testdir/");
 *
 * // Assert that this succeeds
 * assert(error == NULL);
 * ```
 *
 * # Safety
 *
 * It is **safe** under the cases below
 * * The memory pointed to by `path` must contain a valid nul terminator at the end of
 *   the string.
 *
 * # Panic
 *
 * * If the `path` points to NULL, this function panics, i.e. exits with information
 */
struct opendal_error *opendal_operator_create_dir(const struct opendal_operator *op,
                                                  const char *path);

/**
 * \brief Blocking create the directory in `path` with optional cancellation.
 *
 * Pass NULL for `cancel` to run without cancellation.
 */
struct opendal_error *opendal_operator_create_dir_with_cancel(const struct opendal_operator *op,
                                                              const char *path,
                                                              const struct opendal_cancel_token *cancel);

/**
 * \brief Blocking rename the object in `path`.
 *
 * Rename the object in `src` to `dest` blocking by `op`.
 * Error is NULL if successful, otherwise it contains the error code and error message.
 *
 * @param op The opendal_operator created previously
 * @param src The designated source path you want to rename
 * @param dest The designated destination path you want to rename
 * @see opendal_operator
 * @see opendal_error
 * @return NULL if succeeds, otherwise it contains the error code and error message.
 *
 * # Example
 *
 * Following is an example
 * ```C
 * //...prepare your opendal_operator, named op for example
 *
 * // prepare your data
 * char* data = "Hello, World!";
 * opendal_bytes bytes = opendal_bytes { .data = (uint8_t*)data, .len = 13 };
 * opendal_error *error = opendal_operator_write(op, "/testpath", bytes);
 *
 * assert(error == NULL);
 *
 * // now you can rename!
 * opendal_error *error = opendal_operator_rename(op, "/testpath", "/testpath2");
 *
 * // Assert that this succeeds
 * assert(error == NULL);
 * ```
 *
 * # Safety
 *
 * It is **safe** under the cases below
 * * The memory pointed to by `path` must contain a valid nul terminator at the end of
 *   the string.
 *
 * # Panic
 *
 * * If the `src` or `dest` points to NULL, this function panics, i.e. exits with information
 */
struct opendal_error *opendal_operator_rename(const struct opendal_operator *op,
                                              const char *src,
                                              const char *dest);

/**
 * \brief Blocking rename the object from `src` to `dest` with optional cancellation.
 *
 * Pass NULL for `cancel` to run without cancellation.
 */
struct opendal_error *opendal_operator_rename_with_cancel(const struct opendal_operator *op,
                                                          const char *src,
                                                          const char *dest,
                                                          const struct opendal_cancel_token *cancel);

/**
 * \brief Blocking copy the object in `path`.
 *
 * Copy the object in `src` to `dest` blocking by `op`.
 * Error is NULL if successful, otherwise it contains the error code and error message.
 *
 * @param op The opendal_operator created previously
 * @param src The designated source path you want to copy
 * @param dest The designated destination path you want to copy
 * @see opendal_operator
 * @see opendal_error
 * @return NULL if succeeds, otherwise it contains the error code and error message.
 *
 * # Example
 *
 * Following is an example
 * ```C
 * //...prepare your opendal_operator, named op for example
 *
 * // prepare your data
 * char* data = "Hello, World!";
 * opendal_bytes bytes = opendal_bytes { .data = (uint8_t*)data, .len = 13 };
 * opendal_error *error = opendal_operator_write(op, "/testpath", bytes);
 *
 * assert(error == NULL);
 *
 * // now you can rename!
 * opendal_error *error = opendal_operator_copy(op, "/testpath", "/testpath2");
 *
 * // Assert that this succeeds
 * assert(error == NULL);
 * ```
 *
 * # Safety
 *
 * It is **safe** under the cases below
 * * The memory pointed to by `path` must contain a valid nul terminator at the end of
 *   the string.
 *
 * # Panic
 *
 * * If the `src` or `dest` points to NULL, this function panics, i.e. exits with information
 */
struct opendal_error *opendal_operator_copy(const struct opendal_operator *op,
                                            const char *src,
                                            const char *dest);

/**
 * \brief Blocking copy the object in `path` with options.
 *
 * Copy the object from `src` to `dest` blocking by `op`, using the provided
 * `opendal_copy_options` to control the behavior, e.g. `if_not_exists` or
 * `if_match` conditions.
 *
 * @param op The opendal_operator created previously
 * @param src The designated source path you want to copy
 * @param dest The designated destination path you want to copy
 * @param opts The options for the copy operation; pass NULL to use defaults
 * @see opendal_operator
 * @see opendal_copy_options
 * @see opendal_error
 * @return NULL if succeeds, otherwise it contains the error code and error message.
 *
 * # Example
 *
 * Following is an example
 * ```C
 * //...prepare your opendal_operator, named op for example
 *
 * // prepare your data
 * char* data = "Hello, World!";
 * opendal_bytes bytes = opendal_bytes { .data = (uint8_t*)data, .len = 13 };
 * opendal_error *error = opendal_operator_write(op, "/testpath", bytes);
 *
 * assert(error == NULL);
 *
 * // prepare options
 * opendal_copy_options *opts = opendal_copy_options_new();
 * opendal_copy_options_set_if_not_exists(opts, true);
 *
 * // now you can copy with options!
 * opendal_error *error = opendal_operator_copy_with(op, "/testpath", "/testpath2", opts);
 *
 * // Assert that this succeeds
 * assert(error == NULL);
 *
 * // remember to free the options
 * opendal_copy_options_free(opts);
 * ```
 *
 * # Safety
 *
 * It is **safe** under the cases below
 * * The memory pointed to by `src` and `dest` must contain a valid nul terminator at the end of
 *   the string.
 * * If `opts` is not NULL, each non-NULL string member of `*opts` must point to a
 *   readable, nul-terminated C string until this function returns. A string that is not
 *   valid UTF-8 makes this function panic. The `opendal_copy_options` string setters
 *   store the caller's pointer, not a copy.
 *
 * # Panic
 *
 * * If the `src` or `dest` points to NULL, this function panics, i.e. exits with information
 */
struct opendal_error *opendal_operator_copy_with(const struct opendal_operator *op,
                                                 const char *src,
                                                 const char *dest,
                                                 const struct opendal_copy_options *opts);

/**
 * \brief Blocking copy the object from `src` to `dest` with options and optional cancellation.
 *
 * Pass NULL for `opts` to use defaults, and NULL for `cancel` to run without cancellation.
 *
 * # Safety
 *
 * * If `opts` is not NULL, each non-NULL string member of `*opts` must point to a
 *   readable, nul-terminated C string until this function returns. A string that is not
 *   valid UTF-8 makes this function panic. The `opendal_copy_options` string setters
 *   store the caller's pointer, not a copy.
 */
struct opendal_error *opendal_operator_copy_with_cancel(const struct opendal_operator *op,
                                                        const char *src,
                                                        const char *dest,
                                                        const struct opendal_copy_options *opts,
                                                        const struct opendal_cancel_token *cancel);

/**
 * \brief Check whether the operator works properly.
 */
struct opendal_error *opendal_operator_check(const struct opendal_operator *op);

/**
 * \brief Check whether the operator works properly, supporting optional cancellation.
 *
 * Pass NULL for `cancel` to run without cancellation.
 */
struct opendal_error *opendal_operator_check_with_cancel(const struct opendal_operator *op,
                                                         const struct opendal_cancel_token *cancel);

/**
 * \brief Blocking create a copier to copy a file from `src` to `dest`.
 *
 * The returned copier is used to complete a long-running copy operation. Call
 * `opendal_copier_next` repeatedly to make progress, and `opendal_copier_free`
 * to release it once finished.
 *
 * @param op The opendal_operator created previously
 * @param src The designated source path you want to copy
 * @param dest The designated destination path you want to copy
 * @param copier Output pointer receiving the allocated `opendal_copier *` on success, or NULL on failure
 * @see opendal_operator
 * @see opendal_copier
 * @return NULL if the operation succeeds, or an `opendal_error *` on failure.
 *
 * # Safety
 *
 * * The memory pointed to by `src` and `dest` must contain a valid nul terminator at the
 *   end of the string.
 * * `copier` must be a valid, aligned, writable pointer.
 *
 * # Panic
 *
 * * If `src`, `dest`, or `copier` points to NULL, this function panics
 */
struct opendal_error *opendal_operator_copier(const struct opendal_operator *op,
                                              const char *src,
                                              const char *dest,
                                              struct opendal_copier **copier);

/**
 * \brief Blocking create a copier to copy a file from `src` to `dest` with options.
 *
 * This is the same as `opendal_operator_copier` but accepts an `opendal_copy_options`
 * to control the behavior, e.g. `concurrent` or `chunk`. Pass NULL to use defaults.
 *
 * @param op The opendal_operator created previously
 * @param src The designated source path you want to copy
 * @param dest The designated destination path you want to copy
 * @param opts The options for the copy operation; pass NULL to use defaults
 * @param copier Output pointer receiving the allocated `opendal_copier *` on success, or NULL on failure
 * @see opendal_operator_copier
 * @see opendal_copy_options
 * @return NULL if the operation succeeds, or an `opendal_error *` on failure.
 *
 * # Safety
 *
 * * If `opts` is not NULL, each non-NULL string member of `*opts` must point to a
 *   readable, nul-terminated C string until this function returns. A string that is not
 *   valid UTF-8 makes this function panic. The `opendal_copy_options` string setters
 *   store the caller's pointer, not a copy. The returned copier does not read `*opts`,
 *   so the caller can free the options and their strings when this function returns.
 */
struct opendal_error *opendal_operator_copier_with(const struct opendal_operator *op,
                                                   const char *src,
                                                   const char *dest,
                                                   const struct opendal_copy_options *opts,
                                                   struct opendal_copier **copier);

/**
 * \brief Blocking create a copier to copy a file from `src` to `dest` with options and optional cancellation.
 *
 * Pass NULL for `opts` to use defaults, and NULL for `cancel` to run without cancellation.
 * On cancellation or failure, writes NULL to `*copier` and returns an `opendal_error *`
 * (`OPENDAL_CANCELLED` on cancellation).
 *
 * # Safety
 *
 * * If `opts` is not NULL, each non-NULL string member of `*opts` must point to a
 *   readable, nul-terminated C string until this function returns. A string that is not
 *   valid UTF-8 makes this function panic. The `opendal_copy_options` string setters
 *   store the caller's pointer, not a copy. The returned copier does not read `*opts`,
 *   so the caller can free the options and their strings when this function returns.
 */
struct opendal_error *opendal_operator_copier_with_cancel(const struct opendal_operator *op,
                                                          const char *src,
                                                          const char *dest,
                                                          const struct opendal_copy_options *opts,
                                                          const struct opendal_cancel_token *cancel,
                                                          struct opendal_copier **copier);

/**
 * \brief Create a blocking deleter to remove multiple paths.
 *
 * Submit paths with `opendal_deleter_delete` or `opendal_deleter_delete_many`.
 * Call `opendal_deleter_flush` to complete pending deletions and
 * `opendal_deleter_free` to release the handle.
 *
 * @param op The opendal_operator created previously
 * @param deleter_out Output pointer receiving the allocated deleter on success, or NULL on failure
 * @return NULL if the operation succeeds, or an `opendal_error *` on failure.
 *
 * # Safety
 *
 * * `deleter_out` must point to writable storage for an `opendal_deleter *`.
 */
struct opendal_error *opendal_operator_deleter(const struct opendal_operator *op,
                                               struct opendal_deleter **deleter_out);

/**
 * \brief Create a blocking deleter to remove multiple paths, supporting optional cancellation.
 *
 * Pass NULL for `cancel` to run without cancellation. On cancellation or failure,
 * writes NULL to `*deleter_out` and returns an `opendal_error *` (`OPENDAL_CANCELLED`
 * on cancellation).
 */
struct opendal_error *opendal_operator_deleter_with_cancel(const struct opendal_operator *op,
                                                           const struct opendal_cancel_token *cancel,
                                                           struct opendal_deleter **deleter_out);

/**
 * \brief Get information of underlying accessor.
 *
 * # Example
 *
 * ```C
 * /// suppose you have a memory-backed opendal_operator* named op
 * char *scheme;
 * opendal_operator_info *info = opendal_operator_info_new(op);
 *
 * scheme = opendal_operator_info_get_scheme(info);
 * assert(!strcmp(scheme, "memory"));
 *
 * /// free the heap memory
 * opendal_string_free(scheme);
 * opendal_operator_info_free(info);
 * ```
 */
struct opendal_operator_info *opendal_operator_info_new(const struct opendal_operator *op);

/**
 * \brief Free the heap-allocated opendal_operator_info
 */
void opendal_operator_info_free(struct opendal_operator_info *ptr);

/**
 * \brief Return the nul-terminated operator's scheme, i.e. service
 *
 * \note: The string is on heap, free it with opendal_string_free()
 */
char *opendal_operator_info_get_scheme(const struct opendal_operator_info *self);

/**
 * \brief Return the nul-terminated operator's working root path
 *
 * \note: The string is on heap, free it with opendal_string_free()
 */
char *opendal_operator_info_get_root(const struct opendal_operator_info *self);

/**
 * \brief Return the nul-terminated operator backend's name, could be empty if underlying backend has no
 * namespace concept.
 *
 * \note: The string is on heap, free it with opendal_string_free()
 */
char *opendal_operator_info_get_name(const struct opendal_operator_info *self);

/**
 * \brief Write the operator's capability into `cap`.
 */
void opendal_operator_info_get_capability(const struct opendal_operator_info *self,
                                          struct opendal_capability *cap);

/**
 * \brief Presign a read operation.
 *
 * `req` must point to writable storage for a request pointer. On success,
 * writes the request to `*req` and returns NULL; free the request with
 * `opendal_presigned_request_free()`. On failure, writes NULL to `*req` and
 * returns an error that must be freed with `opendal_error_free()`.
 */
struct opendal_error *opendal_operator_presign_read(const struct opendal_operator *op,
                                                    const char *path,
                                                    uint64_t expire_secs,
                                                    struct opendal_presigned_request **req);

/**
 * \brief Presign a read operation with options.
 *
 * `req` must point to writable storage for a request pointer. On success,
 * writes the request to `*req` and returns NULL; free the request with
 * `opendal_presigned_request_free()`. On failure, writes NULL to `*req` and
 * returns an error that must be freed with `opendal_error_free()`.
 *
 * # Safety
 *
 * * If `opts` is not NULL, each non-NULL string member of `*opts` must point to a
 *   readable, nul-terminated C string until this function returns. A string that is not
 *   valid UTF-8 makes this function panic. The `opendal_read_options` string setters
 *   store the caller's pointer, not a copy.
 */
struct opendal_error *opendal_operator_presign_read_with(const struct opendal_operator *op,
                                                         const char *path,
                                                         uint64_t expire_secs,
                                                         const struct opendal_read_options *opts,
                                                         struct opendal_presigned_request **req);

/**
 * \brief Presign a read operation with options and optional cancellation.
 *
 * Pass NULL for `opts` to use defaults, and NULL for `cancel` to run without cancellation.
 * On cancellation or failure, writes NULL to `*req` and returns an `opendal_error *`
 * (`OPENDAL_CANCELLED` on cancellation).
 *
 * # Safety
 *
 * * If `opts` is not NULL, each non-NULL string member of `*opts` must point to a
 *   readable, nul-terminated C string until this function returns. A string that is not
 *   valid UTF-8 makes this function panic. The `opendal_read_options` string setters
 *   store the caller's pointer, not a copy.
 */
struct opendal_error *opendal_operator_presign_read_with_cancel(const struct opendal_operator *op,
                                                                const char *path,
                                                                uint64_t expire_secs,
                                                                const struct opendal_read_options *opts,
                                                                const struct opendal_cancel_token *cancel,
                                                                struct opendal_presigned_request **req);

/**
 * \brief Presign a write operation.
 *
 * `req` must point to writable storage for a request pointer. On success,
 * writes the request to `*req` and returns NULL; free the request with
 * `opendal_presigned_request_free()`. On failure, writes NULL to `*req` and
 * returns an error that must be freed with `opendal_error_free()`.
 */
struct opendal_error *opendal_operator_presign_write(const struct opendal_operator *op,
                                                     const char *path,
                                                     uint64_t expire_secs,
                                                     struct opendal_presigned_request **req);

/**
 * \brief Presign a write operation with options.
 *
 * `req` must point to writable storage for a request pointer. On success,
 * writes the request to `*req` and returns NULL; free the request with
 * `opendal_presigned_request_free()`. On failure, writes NULL to `*req` and
 * returns an error that must be freed with `opendal_error_free()`.
 *
 * # Safety
 *
 * * If `opts` is not NULL, each non-NULL string member of `*opts` must point to a
 *   readable, nul-terminated C string until this function returns. A non-NULL
 *   `user_metadata` must point to `user_metadata_len` readable pairs, and each non-NULL
 *   key and value in them to a readable, nul-terminated C string, until this function
 *   returns. A string that is not valid UTF-8 makes this function panic. The
 *   `opendal_write_options` string and user metadata setters store the caller's
 *   pointers, not copies.
 */
struct opendal_error *opendal_operator_presign_write_with(const struct opendal_operator *op,
                                                          const char *path,
                                                          uint64_t expire_secs,
                                                          const struct opendal_write_options *opts,
                                                          struct opendal_presigned_request **req);

/**
 * \brief Presign a write operation with options and optional cancellation.
 *
 * Pass NULL for `opts` to use defaults, and NULL for `cancel` to run without cancellation.
 * On cancellation or failure, writes NULL to `*req` and returns an `opendal_error *`
 * (`OPENDAL_CANCELLED` on cancellation).
 *
 * # Safety
 *
 * * If `opts` is not NULL, each non-NULL string member of `*opts` must point to a
 *   readable, nul-terminated C string until this function returns. A non-NULL
 *   `user_metadata` must point to `user_metadata_len` readable pairs, and each non-NULL
 *   key and value in them to a readable, nul-terminated C string, until this function
 *   returns. A string that is not valid UTF-8 makes this function panic. The
 *   `opendal_write_options` string and user metadata setters store the caller's
 *   pointers, not copies.
 */
struct opendal_error *opendal_operator_presign_write_with_cancel(const struct opendal_operator *op,
                                                                 const char *path,
                                                                 uint64_t expire_secs,
                                                                 const struct opendal_write_options *opts,
                                                                 const struct opendal_cancel_token *cancel,
                                                                 struct opendal_presigned_request **req);

/**
 * \brief Presign a delete operation.
 *
 * `req` must point to writable storage for a request pointer. On success,
 * writes the request to `*req` and returns NULL; free the request with
 * `opendal_presigned_request_free()`. On failure, writes NULL to `*req` and
 * returns an error that must be freed with `opendal_error_free()`.
 */
struct opendal_error *opendal_operator_presign_delete(const struct opendal_operator *op,
                                                      const char *path,
                                                      uint64_t expire_secs,
                                                      struct opendal_presigned_request **req);

/**
 * \brief Presign a delete operation with options.
 *
 * `req` must point to writable storage for a request pointer. On success,
 * writes the request to `*req` and returns NULL; free the request with
 * `opendal_presigned_request_free()`. On failure, writes NULL to `*req` and
 * returns an error that must be freed with `opendal_error_free()`.
 *
 * # Safety
 *
 * * If `opts` is not NULL, each non-NULL string member of `*opts` must point to a
 *   readable, nul-terminated C string until this function returns. A string that is not
 *   valid UTF-8 makes this function panic. `opendal_delete_options_set_version` stores
 *   a copy of its string, which meets this.
 */
struct opendal_error *opendal_operator_presign_delete_with(const struct opendal_operator *op,
                                                           const char *path,
                                                           uint64_t expire_secs,
                                                           const struct opendal_delete_options *opts,
                                                           struct opendal_presigned_request **req);

/**
 * \brief Presign a delete operation with options and optional cancellation.
 *
 * Pass NULL for `opts` to use defaults, and NULL for `cancel` to run without cancellation.
 * On cancellation or failure, writes NULL to `*req` and returns an `opendal_error *`
 * (`OPENDAL_CANCELLED` on cancellation).
 *
 * # Safety
 *
 * * If `opts` is not NULL, each non-NULL string member of `*opts` must point to a
 *   readable, nul-terminated C string until this function returns. A string that is not
 *   valid UTF-8 makes this function panic. `opendal_delete_options_set_version` stores
 *   a copy of its string, which meets this.
 */
struct opendal_error *opendal_operator_presign_delete_with_cancel(const struct opendal_operator *op,
                                                                  const char *path,
                                                                  uint64_t expire_secs,
                                                                  const struct opendal_delete_options *opts,
                                                                  const struct opendal_cancel_token *cancel,
                                                                  struct opendal_presigned_request **req);

/**
 * \brief Presign a stat operation.
 *
 * `req` must point to writable storage for a request pointer. On success,
 * writes the request to `*req` and returns NULL; free the request with
 * `opendal_presigned_request_free()`. On failure, writes NULL to `*req` and
 * returns an error that must be freed with `opendal_error_free()`.
 */
struct opendal_error *opendal_operator_presign_stat(const struct opendal_operator *op,
                                                    const char *path,
                                                    uint64_t expire_secs,
                                                    struct opendal_presigned_request **req);

/**
 * \brief Presign a stat operation with options.
 *
 * `req` must point to writable storage for a request pointer. On success,
 * writes the request to `*req` and returns NULL; free the request with
 * `opendal_presigned_request_free()`. On failure, writes NULL to `*req` and
 * returns an error that must be freed with `opendal_error_free()`.
 *
 * # Safety
 *
 * * If `opts` is not NULL, each non-NULL string member of `*opts` must point to a
 *   readable, nul-terminated C string until this function returns. A string that is not
 *   valid UTF-8 makes this function panic. The `opendal_stat_options` string setters
 *   store the caller's pointer, not a copy.
 */
struct opendal_error *opendal_operator_presign_stat_with(const struct opendal_operator *op,
                                                         const char *path,
                                                         uint64_t expire_secs,
                                                         const struct opendal_stat_options *opts,
                                                         struct opendal_presigned_request **req);

/**
 * \brief Presign a stat operation with options and optional cancellation.
 *
 * Pass NULL for `opts` to use defaults, and NULL for `cancel` to run without cancellation.
 * On cancellation or failure, writes NULL to `*req` and returns an `opendal_error *`
 * (`OPENDAL_CANCELLED` on cancellation).
 *
 * # Safety
 *
 * * If `opts` is not NULL, each non-NULL string member of `*opts` must point to a
 *   readable, nul-terminated C string until this function returns. A string that is not
 *   valid UTF-8 makes this function panic. The `opendal_stat_options` string setters
 *   store the caller's pointer, not a copy.
 */
struct opendal_error *opendal_operator_presign_stat_with_cancel(const struct opendal_operator *op,
                                                                const char *path,
                                                                uint64_t expire_secs,
                                                                const struct opendal_stat_options *opts,
                                                                const struct opendal_cancel_token *cancel,
                                                                struct opendal_presigned_request **req);

/**
 * Get the method of the presigned request.
 */
const char *opendal_presigned_request_method(const struct opendal_presigned_request *req);

/**
 * Get the URI of the presigned request.
 */
const char *opendal_presigned_request_uri(const struct opendal_presigned_request *req);

/**
 * Get the headers of the presigned request.
 */
const struct opendal_http_header_pair *opendal_presigned_request_headers(const struct opendal_presigned_request *req);

/**
 * Get the length of the headers of the presigned request.
 */
uintptr_t opendal_presigned_request_headers_len(const struct opendal_presigned_request *req);

/**
 * \brief Free the presigned request.
 */
void opendal_presigned_request_free(struct opendal_presigned_request *req);

/**
 * \brief Frees a heap-allocated string returned by OpenDAL C APIs.
 *
 * \note Only pass pointers returned from OpenDAL APIs that transfer string ownership.
 */
void opendal_string_free(char *ptr);

/**
 * \brief Frees the heap memory used by the opendal_bytes
 */
void opendal_bytes_free(struct opendal_bytes *ptr);

/**
 * \brief Construct a heap-allocated opendal_list_options with default values.
 *
 * @return A new opendal_list_options with all options set to their defaults.
 *
 * @see opendal_list_options_free
 */
struct opendal_list_options *opendal_list_options_new(void);

/**
 * \brief Set `recursive`.
 *
 * Whether to list recursively under the prefix; default `false`.
 *
 * Setting this option to `true` requires the operator's effective
 * `opendal_capability.list_with_recursive` capability.
 *
 * @param opts The opendal_list_options to modify.
 * @param recursive The value to set.
 */
void opendal_list_options_set_recursive(struct opendal_list_options *opts, bool recursive);

/**
 * \brief Set `limit`.
 *
 * Maximum results per request (backend hint) to control memory and throttling.
 *
 * @param opts The opendal_list_options to modify.
 * @param limit The value to set; `0` unsets it.
 */
void opendal_list_options_set_limit(struct opendal_list_options *opts, uintptr_t limit);

/**
 * \brief Set `start_after`.
 *
 * Start listing after this key, excluding the key itself.
 *
 * Setting this requires `opendal_capability.list_with_start_after`.
 *
 * @param opts The opendal_list_options to modify.
 * @param start_after The string to copy; NULL unsets it.
 */
void opendal_list_options_set_start_after(struct opendal_list_options *opts,
                                          const char *start_after);

/**
 * \brief Set `versions`.
 *
 * Include object versions; default `false`.
 *
 * Requires `opendal_capability.list_with_versions`.
 *
 * @param opts The opendal_list_options to modify.
 * @param versions The value to set.
 */
void opendal_list_options_set_versions(struct opendal_list_options *opts, bool versions);

/**
 * \brief Set `deleted`.
 *
 * Include delete markers; default `false`.
 *
 * Requires `opendal_capability.list_with_deleted`.
 *
 * @param opts The opendal_list_options to modify.
 * @param deleted The value to set.
 */
void opendal_list_options_set_deleted(struct opendal_list_options *opts, bool deleted);

/**
 * \brief Free the heap memory used by opendal_list_options.
 *
 * @param opts The opendal_list_options to free.
 */
void opendal_list_options_free(struct opendal_list_options *opts);

/**
 * \brief Construct a heap-allocated opendal_stat_options with default values.
 *
 * @return A new opendal_stat_options with all options set to their defaults.
 *
 * @see opendal_stat_options_free
 */
struct opendal_stat_options *opendal_stat_options_new(void);

/**
 * \brief Set `version`.
 *
 * Stat the given version of the file instead of the current one.
 *
 * This selects which stored version the stat describes; it is not a
 * condition on the file. A version that does not exist returns
 * `OPENDAL_NOT_FOUND`.
 *
 * Check `opendal_capability.stat_with_version` before using this
 * option.
 *
 * A non-NULL `version` must point to a readable, nul-terminated UTF-8 string. The
 * setter stores it without copying it, so the string must stay valid until a
 * function that takes `opts`, such as `opendal_operator_stat_with()`, returns.
 *
 * @param opts The opendal_stat_options to modify.
 * @param version The string to borrow; NULL unsets it.
 */
void opendal_stat_options_set_version(struct opendal_stat_options *opts, const char *version);

/**
 * \brief Set `if_match`.
 *
 * Stat only when the file has this exact ETag.
 *
 * The condition succeeds when the file exists and its ETag equals this
 * value. A file with a different ETag returns
 * `OPENDAL_CONDITION_NOT_MATCH`; a missing file returns
 * `OPENDAL_NOT_FOUND`. Only concrete ETag values are
 * portable; a wildcard such as `"*"` has no portable meaning here.
 *
 * The operation returns `OPENDAL_UNSUPPORTED` when the
 * service does not advertise `opendal_capability.stat_with_if_match`.
 *
 * A non-NULL `if_match` must point to a readable, nul-terminated UTF-8 string. The
 * setter stores it without copying it, so the string must stay valid until a
 * function that takes `opts`, such as `opendal_operator_stat_with()`, returns.
 *
 * @param opts The opendal_stat_options to modify.
 * @param if_match The string to borrow; NULL unsets it.
 */
void opendal_stat_options_set_if_match(struct opendal_stat_options *opts, const char *if_match);

/**
 * \brief Set `if_none_match`.
 *
 * Stat only when the file does not have this ETag.
 *
 * With a concrete ETag value, the condition succeeds when the file
 * exists with a different ETag. A file whose ETag equals this value
 * returns `OPENDAL_CONDITION_NOT_MATCH`; a missing file
 * returns `OPENDAL_NOT_FOUND`. Only concrete ETag values
 * are portable; a wildcard such as `"*"` has no portable meaning here.
 *
 * The operation returns `OPENDAL_UNSUPPORTED` when the
 * service does not advertise
 * `opendal_capability.stat_with_if_none_match`.
 *
 * A non-NULL `if_none_match` must point to a readable, nul-terminated UTF-8
 * string. The setter stores it without copying it, so the string must stay valid
 * until a function that takes `opts`, such as `opendal_operator_stat_with()`,
 * returns.
 *
 * @param opts The opendal_stat_options to modify.
 * @param if_none_match The string to borrow; NULL unsets it.
 */
void opendal_stat_options_set_if_none_match(struct opendal_stat_options *opts,
                                            const char *if_none_match);

/**
 * \brief Set `if_modified_since`.
 *
 * Stat only when the file was modified after this timestamp.
 *
 * The condition succeeds when the file exists and was modified after
 * this time. A file not modified since this time returns
 * `OPENDAL_CONDITION_NOT_MATCH`; a missing file returns
 * `OPENDAL_NOT_FOUND`.
 *
 * The operation returns `OPENDAL_UNSUPPORTED` when the
 * service does not advertise
 * `opendal_capability.stat_with_if_modified_since`.
 *
 * The setter also sets `has_if_modified_since`. A value out of range fails the
 * operation with `OPENDAL_CONFIG_INVALID`.
 *
 * @param opts The opendal_stat_options to modify.
 * @param if_modified_since Milliseconds since the Unix epoch.
 */
void opendal_stat_options_set_if_modified_since(struct opendal_stat_options *opts,
                                                int64_t if_modified_since);

/**
 * \brief Set `if_unmodified_since`.
 *
 * Stat only when the file was not modified after this timestamp.
 *
 * The condition succeeds when the file exists and was not modified
 * after this time. A file modified after this time returns
 * `OPENDAL_CONDITION_NOT_MATCH`; a missing file returns
 * `OPENDAL_NOT_FOUND`.
 *
 * The operation returns `OPENDAL_UNSUPPORTED` when the
 * service does not advertise
 * `opendal_capability.stat_with_if_unmodified_since`.
 *
 * The setter also sets `has_if_unmodified_since`. A value out of range fails the
 * operation with `OPENDAL_CONFIG_INVALID`.
 *
 * @param opts The opendal_stat_options to modify.
 * @param if_unmodified_since Milliseconds since the Unix epoch.
 */
void opendal_stat_options_set_if_unmodified_since(struct opendal_stat_options *opts,
                                                  int64_t if_unmodified_since);

/**
 * \brief Set `override_content_type`.
 *
 * Request a `content-type` response header override from services that
 * support it, including for presigned stat requests.
 *
 * A non-NULL `override_content_type` must point to a readable, nul-terminated
 * UTF-8 string. The setter stores it without copying it, so the string must stay
 * valid until a function that takes `opts`, such as
 * `opendal_operator_stat_with()`, returns.
 *
 * @param opts The opendal_stat_options to modify.
 * @param override_content_type The string to borrow; NULL unsets it.
 */
void opendal_stat_options_set_override_content_type(struct opendal_stat_options *opts,
                                                    const char *override_content_type);

/**
 * \brief Set `override_cache_control`.
 *
 * Request a `cache-control` response header override from services that
 * support it, including for presigned stat requests.
 *
 * A non-NULL `override_cache_control` must point to a readable, nul-terminated
 * UTF-8 string. The setter stores it without copying it, so the string must stay
 * valid until a function that takes `opts`, such as
 * `opendal_operator_stat_with()`, returns.
 *
 * @param opts The opendal_stat_options to modify.
 * @param override_cache_control The string to borrow; NULL unsets it.
 */
void opendal_stat_options_set_override_cache_control(struct opendal_stat_options *opts,
                                                     const char *override_cache_control);

/**
 * \brief Set `override_content_disposition`.
 *
 * Request a `content-disposition` response header override from services
 * that support it, including for presigned stat requests.
 *
 * A non-NULL `override_content_disposition` must point to a readable,
 * nul-terminated UTF-8 string. The setter stores it without copying it, so the
 * string must stay valid until a function that takes `opts`, such as
 * `opendal_operator_stat_with()`, returns.
 *
 * @param opts The opendal_stat_options to modify.
 * @param override_content_disposition The string to borrow; NULL unsets it.
 */
void opendal_stat_options_set_override_content_disposition(struct opendal_stat_options *opts,
                                                           const char *override_content_disposition);

/**
 * \brief Free the heap memory used by opendal_stat_options.
 *
 * @param opts The opendal_stat_options to free.
 */
void opendal_stat_options_free(struct opendal_stat_options *opts);

/**
 * \brief Construct a heap-allocated opendal_delete_options with default values.
 *
 * @return A new opendal_delete_options with all options set to their defaults.
 *
 * @see opendal_delete_options_free
 */
struct opendal_delete_options *opendal_delete_options_new(void);

/**
 * \brief Set `version`.
 *
 * Delete the given version of the file instead of the current one.
 *
 * This selects which stored version the delete removes; it is not a
 * condition on the file.
 *
 * Check `opendal_capability.delete_with_version` before using this
 * option.
 *
 * @param opts The opendal_delete_options to modify.
 * @param version The string to copy; NULL unsets it.
 */
void opendal_delete_options_set_version(struct opendal_delete_options *opts, const char *version);

/**
 * \brief Set `recursive`.
 *
 * Whether to delete the target recursively.
 *
 * The default, `false`, deletes a single object. With `true`, a trailing
 * slash (for example, `"a/"`) scopes deletion to a directory and its
 * descendants across services. Prefix matching for paths without a
 * trailing slash is service-specific. On prefix-based services such as
 * `memory`, `"a"` also matches entries under `"ab/"`.
 *
 * With `true`, the operation returns `OPENDAL_UNSUPPORTED`
 * when the service does not advertise
 * `opendal_capability.delete_with_recursive`.
 *
 * @param opts The opendal_delete_options to modify.
 * @param recursive The value to set.
 */
void opendal_delete_options_set_recursive(struct opendal_delete_options *opts, bool recursive);

/**
 * \brief Free the heap memory used by opendal_delete_options.
 *
 * @param opts The opendal_delete_options to free.
 */
void opendal_delete_options_free(struct opendal_delete_options *opts);

/**
 * \brief Construct a heap-allocated opendal_read_options with default values.
 *
 * @return A new opendal_read_options with all options set to their defaults.
 *
 * @see opendal_read_options_free
 */
struct opendal_read_options *opendal_read_options_new(void);

/**
 * \brief Set the range to `length` bytes from `offset`.
 *
 * Read from this byte offset instead of from the start of the file.
 *
 * An offset at or beyond the end of the file can return an empty buffer or
 * fail the read, depending on the service and on `chunk`.
 *
 * Read this many bytes from `offset`.
 *
 * A `length` of `0` validates the other options, then returns an empty
 * buffer without accessing storage. When `length` is positive, a file that
 * ends before `offset` plus `length` fails the read.
 *
 * The setter also sets `has_length`.
 *
 * @param opts The opendal_read_options to modify.
 * @param offset The byte offset to read from.
 * @param length The number of bytes to read.
 */
void opendal_read_options_set_range(struct opendal_read_options *opts,
                                    uint64_t offset,
                                    uint64_t length);

/**
 * \brief Set the range to start at `offset` and continue to the end of the file.
 *
 * Read from this byte offset instead of from the start of the file.
 *
 * An offset at or beyond the end of the file can return an empty buffer or
 * fail the read, depending on the service and on `chunk`.
 *
 * The setter also clears `has_length` and sets `length` to `0`.
 *
 * @param opts The opendal_read_options to modify.
 * @param offset The byte offset to read from.
 */
void opendal_read_options_set_range_from(struct opendal_read_options *opts, uint64_t offset);

/**
 * \brief Set `version`.
 *
 * Read the given version of the file instead of the current one.
 *
 * This selects which stored version the read returns; it is not a
 * condition on the file. A version that does not exist returns
 * `OPENDAL_NOT_FOUND`.
 *
 * Check `opendal_capability.read_with_version` before using this
 * option.
 *
 * A non-NULL `version` must point to a readable, nul-terminated UTF-8 string. The
 * setter stores it without copying it, so the string must stay valid until a
 * function that takes `opts`, such as `opendal_operator_read_with()`, returns.
 *
 * @param opts The opendal_read_options to modify.
 * @param version The string to borrow; NULL unsets it.
 */
void opendal_read_options_set_version(struct opendal_read_options *opts, const char *version);

/**
 * \brief Set `if_match`.
 *
 * Read only when the file has this exact ETag.
 *
 * The condition succeeds when the file exists and its ETag equals this
 * value. A file with a different ETag returns
 * `OPENDAL_CONDITION_NOT_MATCH`; a missing file returns
 * `OPENDAL_NOT_FOUND`. Only concrete ETag values are
 * portable; a wildcard such as `"*"` has no portable meaning here.
 *
 * The operation returns `OPENDAL_UNSUPPORTED` when the
 * service does not advertise `opendal_capability.read_with_if_match`.
 *
 * A non-NULL `if_match` must point to a readable, nul-terminated UTF-8 string. The
 * setter stores it without copying it, so the string must stay valid until a
 * function that takes `opts`, such as `opendal_operator_read_with()`, returns.
 *
 * @param opts The opendal_read_options to modify.
 * @param if_match The string to borrow; NULL unsets it.
 */
void opendal_read_options_set_if_match(struct opendal_read_options *opts, const char *if_match);

/**
 * \brief Set `if_none_match`.
 *
 * Read only when the file does not have this ETag.
 *
 * With a concrete ETag value, the condition succeeds when the file
 * exists with a different ETag. A file whose ETag equals this value
 * returns `OPENDAL_CONDITION_NOT_MATCH`; a missing file
 * returns `OPENDAL_NOT_FOUND`. Only concrete ETag values
 * are portable; a wildcard such as `"*"` has no portable meaning here.
 *
 * The operation returns `OPENDAL_UNSUPPORTED` when the
 * service does not advertise
 * `opendal_capability.read_with_if_none_match`.
 *
 * A non-NULL `if_none_match` must point to a readable, nul-terminated UTF-8
 * string. The setter stores it without copying it, so the string must stay valid
 * until a function that takes `opts`, such as `opendal_operator_read_with()`,
 * returns.
 *
 * @param opts The opendal_read_options to modify.
 * @param if_none_match The string to borrow; NULL unsets it.
 */
void opendal_read_options_set_if_none_match(struct opendal_read_options *opts,
                                            const char *if_none_match);

/**
 * \brief Set `if_modified_since`.
 *
 * Read only when the file was modified after this timestamp.
 *
 * The condition succeeds when the file exists and was modified after
 * this time. A file not modified since this time returns
 * `OPENDAL_CONDITION_NOT_MATCH`; a missing file returns
 * `OPENDAL_NOT_FOUND`.
 *
 * The operation returns `OPENDAL_UNSUPPORTED` when the
 * service does not advertise
 * `opendal_capability.read_with_if_modified_since`.
 *
 * The setter also sets `has_if_modified_since`. A value out of range fails the
 * operation with `OPENDAL_CONFIG_INVALID`.
 *
 * @param opts The opendal_read_options to modify.
 * @param if_modified_since Milliseconds since the Unix epoch.
 */
void opendal_read_options_set_if_modified_since(struct opendal_read_options *opts,
                                                int64_t if_modified_since);

/**
 * \brief Set `if_unmodified_since`.
 *
 * Read only when the file was not modified after this timestamp.
 *
 * The condition succeeds when the file exists and was not modified
 * after this time. A file modified after this time returns
 * `OPENDAL_CONDITION_NOT_MATCH`; a missing file returns
 * `OPENDAL_NOT_FOUND`.
 *
 * The operation returns `OPENDAL_UNSUPPORTED` when the
 * service does not advertise
 * `opendal_capability.read_with_if_unmodified_since`.
 *
 * The setter also sets `has_if_unmodified_since`. A value out of range fails the
 * operation with `OPENDAL_CONFIG_INVALID`.
 *
 * @param opts The opendal_read_options to modify.
 * @param if_unmodified_since Milliseconds since the Unix epoch.
 */
void opendal_read_options_set_if_unmodified_since(struct opendal_read_options *opts,
                                                  int64_t if_unmodified_since);

/**
 * \brief Set `concurrent`.
 *
 * Set `concurrent` for the operation.
 *
 * OpenDAL reads a file without concurrency by default. This is not efficient for cases when users
 * read large chunks of data. By setting `concurrent` together with `chunk`, opendal will read
 * files concurrently on supported storage services.
 *
 * By setting `concurrent`, opendal will fetch chunks concurrently with
 * the given chunk size. Without `chunk`, OpenDAL does not read concurrently.
 * `0` has the same behavior as `1`.
 *
 * @param opts The opendal_read_options to modify.
 * @param concurrent The value to set; `0` is the default.
 */
void opendal_read_options_set_concurrent(struct opendal_read_options *opts, uintptr_t concurrent);

/**
 * \brief Set `chunk`.
 *
 * Set `chunk` for the operation.
 *
 * By default, OpenDAL reads the range with a single request instead of in chunks.
 * Users can set chunk
 * based on their own needs.
 * `0` has the same behavior as leaving it unset.
 *
 * A read with a positive `chunk` and an open-ended range, such as no range or one that
 * `opendal_read_options_set_range_from()` sets, first
 * stats the file to learn its length, unless `content_length_hint` is set.
 * That stat carries the read's version and conditions, so each of them
 * also needs its stat capability, such as
 * `opendal_capability.stat_with_if_modified_since` for
 * `if_modified_since`; otherwise the read returns
 * `OPENDAL_UNSUPPORTED`.
 *
 * The setter also sets `has_chunk`.
 *
 * @param opts The opendal_read_options to modify.
 * @param chunk The value to set.
 */
void opendal_read_options_set_chunk(struct opendal_read_options *opts, uintptr_t chunk);

/**
 * \brief Set `gap`.
 *
 * A read selects one byte range, so `gap`, which merges nearby ranges, has
 * no effect.
 *
 * The setter also sets `has_gap`.
 *
 * @param opts The opendal_read_options to modify.
 * @param gap The value to set.
 */
void opendal_read_options_set_gap(struct opendal_read_options *opts, uintptr_t gap);

/**
 * \brief Set `content_length_hint`.
 *
 * Known content length of the object.
 *
 * This is an execution hint that allows OpenDAL to avoid extra metadata
 * requests while planning reads. It must not be used as an object identity
 * or consistency condition.
 *
 * The setter also sets `has_content_length_hint`.
 *
 * @param opts The opendal_read_options to modify.
 * @param content_length_hint The value to set.
 */
void opendal_read_options_set_content_length_hint(struct opendal_read_options *opts,
                                                  uint64_t content_length_hint);

/**
 * \brief Set `override_content_type`.
 *
 * Request a `content-type` response header override from services that
 * support it, including for presigned read requests.
 *
 * A non-NULL `override_content_type` must point to a readable, nul-terminated
 * UTF-8 string. The setter stores it without copying it, so the string must stay
 * valid until a function that takes `opts`, such as
 * `opendal_operator_read_with()`, returns.
 *
 * @param opts The opendal_read_options to modify.
 * @param override_content_type The string to borrow; NULL unsets it.
 */
void opendal_read_options_set_override_content_type(struct opendal_read_options *opts,
                                                    const char *override_content_type);

/**
 * \brief Set `override_cache_control`.
 *
 * Request a `cache-control` response header override from services that
 * support it, including for presigned read requests.
 *
 * A non-NULL `override_cache_control` must point to a readable, nul-terminated
 * UTF-8 string. The setter stores it without copying it, so the string must stay
 * valid until a function that takes `opts`, such as
 * `opendal_operator_read_with()`, returns.
 *
 * @param opts The opendal_read_options to modify.
 * @param override_cache_control The string to borrow; NULL unsets it.
 */
void opendal_read_options_set_override_cache_control(struct opendal_read_options *opts,
                                                     const char *override_cache_control);

/**
 * \brief Set `override_content_disposition`.
 *
 * Request a `content-disposition` response header override from services
 * that support it, including for presigned read requests.
 *
 * A non-NULL `override_content_disposition` must point to a readable,
 * nul-terminated UTF-8 string. The setter stores it without copying it, so the
 * string must stay valid until a function that takes `opts`, such as
 * `opendal_operator_read_with()`, returns.
 *
 * @param opts The opendal_read_options to modify.
 * @param override_content_disposition The string to borrow; NULL unsets it.
 */
void opendal_read_options_set_override_content_disposition(struct opendal_read_options *opts,
                                                           const char *override_content_disposition);

/**
 * \brief Free the heap memory used by opendal_read_options.
 *
 * @param opts The opendal_read_options to free.
 */
void opendal_read_options_free(struct opendal_read_options *opts);

/**
 * \brief Construct a heap-allocated opendal_reader_options with default values.
 *
 * @return A new opendal_reader_options with all options set to their defaults.
 *
 * @see opendal_reader_options_free
 */
struct opendal_reader_options *opendal_reader_options_new(void);

/**
 * \brief Set `version`.
 *
 * Read the given version of the file instead of the current one.
 *
 * This selects which stored version the reader returns; it is not a
 * condition on the file. A version that does not exist returns
 * `OPENDAL_NOT_FOUND`.
 *
 * Check `opendal_capability.read_with_version` before using this
 * option.
 *
 * A non-NULL `version` must point to a readable, nul-terminated UTF-8 string. The
 * setter stores it without copying it, so the string must stay valid until a
 * function that takes `opts`, such as `opendal_operator_reader_with()`, returns.
 *
 * @param opts The opendal_reader_options to modify.
 * @param version The string to borrow; NULL unsets it.
 */
void opendal_reader_options_set_version(struct opendal_reader_options *opts, const char *version);

/**
 * \brief Set `if_match`.
 *
 * Read only when the file has this exact ETag.
 *
 * The condition succeeds when the file exists and its ETag equals this
 * value. A file with a different ETag returns
 * `OPENDAL_CONDITION_NOT_MATCH`; a missing file returns
 * `OPENDAL_NOT_FOUND`. Only concrete ETag values are
 * portable; a wildcard such as `"*"` has no portable meaning here.
 *
 * The operation returns `OPENDAL_UNSUPPORTED` when the
 * service does not advertise `opendal_capability.read_with_if_match`.
 *
 * A non-NULL `if_match` must point to a readable, nul-terminated UTF-8 string. The
 * setter stores it without copying it, so the string must stay valid until a
 * function that takes `opts`, such as `opendal_operator_reader_with()`, returns.
 *
 * @param opts The opendal_reader_options to modify.
 * @param if_match The string to borrow; NULL unsets it.
 */
void opendal_reader_options_set_if_match(struct opendal_reader_options *opts, const char *if_match);

/**
 * \brief Set `if_none_match`.
 *
 * Read only when the file does not have this ETag.
 *
 * With a concrete ETag value, the condition succeeds when the file
 * exists with a different ETag. A file whose ETag equals this value
 * returns `OPENDAL_CONDITION_NOT_MATCH`; a missing file
 * returns `OPENDAL_NOT_FOUND`. Only concrete ETag values
 * are portable; a wildcard such as `"*"` has no portable meaning here.
 *
 * The operation returns `OPENDAL_UNSUPPORTED` when the
 * service does not advertise
 * `opendal_capability.read_with_if_none_match`.
 *
 * A non-NULL `if_none_match` must point to a readable, nul-terminated UTF-8
 * string. The setter stores it without copying it, so the string must stay valid
 * until a function that takes `opts`, such as `opendal_operator_reader_with()`,
 * returns.
 *
 * @param opts The opendal_reader_options to modify.
 * @param if_none_match The string to borrow; NULL unsets it.
 */
void opendal_reader_options_set_if_none_match(struct opendal_reader_options *opts,
                                              const char *if_none_match);

/**
 * \brief Set `if_modified_since`.
 *
 * Read only when the file was modified after this timestamp.
 *
 * The condition succeeds when the file exists and was modified after
 * this time. A file not modified since this time returns
 * `OPENDAL_CONDITION_NOT_MATCH`; a missing file returns
 * `OPENDAL_NOT_FOUND`.
 *
 * The operation returns `OPENDAL_UNSUPPORTED` when the
 * service does not advertise
 * `opendal_capability.read_with_if_modified_since`.
 *
 * The setter also sets `has_if_modified_since`. A value out of range fails the
 * operation with `OPENDAL_CONFIG_INVALID`.
 *
 * @param opts The opendal_reader_options to modify.
 * @param if_modified_since Milliseconds since the Unix epoch.
 */
void opendal_reader_options_set_if_modified_since(struct opendal_reader_options *opts,
                                                  int64_t if_modified_since);

/**
 * \brief Set `if_unmodified_since`.
 *
 * Read only when the file was not modified after this timestamp.
 *
 * The condition succeeds when the file exists and was not modified
 * after this time. A file modified after this time returns
 * `OPENDAL_CONDITION_NOT_MATCH`; a missing file returns
 * `OPENDAL_NOT_FOUND`.
 *
 * The operation returns `OPENDAL_UNSUPPORTED` when the
 * service does not advertise
 * `opendal_capability.read_with_if_unmodified_since`.
 *
 * The setter also sets `has_if_unmodified_since`. A value out of range fails the
 * operation with `OPENDAL_CONFIG_INVALID`.
 *
 * @param opts The opendal_reader_options to modify.
 * @param if_unmodified_since Milliseconds since the Unix epoch.
 */
void opendal_reader_options_set_if_unmodified_since(struct opendal_reader_options *opts,
                                                    int64_t if_unmodified_since);

/**
 * \brief Set `content_length_hint`.
 *
 * Known content length of the object.
 *
 * This is an execution hint that allows OpenDAL to avoid extra metadata
 * requests while planning reads. It must not be used as an object identity
 * or consistency condition.
 *
 * The setter also sets `has_content_length_hint`.
 *
 * @param opts The opendal_reader_options to modify.
 * @param content_length_hint The value to set.
 */
void opendal_reader_options_set_content_length_hint(struct opendal_reader_options *opts,
                                                    uint64_t content_length_hint);

/**
 * \brief Set `concurrent`.
 *
 * Set `concurrent` for the operation.
 *
 * OpenDAL reads a file without concurrency by default. This is not efficient for cases when users
 * read large chunks of data. By setting `concurrent` together with `chunk`, opendal will read
 * files concurrently on supported storage services.
 *
 * By setting `concurrent`, opendal will fetch chunks concurrently with
 * the given chunk size. Without `chunk`, a reader from
 * `opendal_operator_reader_with()` does not read concurrently.
 * `0` has the same behavior as `1`.
 *
 * @param opts The opendal_reader_options to modify.
 * @param concurrent The value to set; `0` is the default.
 */
void opendal_reader_options_set_concurrent(struct opendal_reader_options *opts,
                                           uintptr_t concurrent);

/**
 * \brief Set `chunk`.
 *
 * Set `chunk` for the operation.
 *
 * By default, OpenDAL reads each range with a single request instead of in chunks. Users can set
 * chunk based on their own needs.
 * `0` has the same behavior as leaving it unset.
 *
 * `opendal_operator_reader_with()` with a positive `chunk` first stats the file
 * to learn its length, unless `content_length_hint` is set.
 * That stat carries the reader's version and conditions, so each of them
 * also needs its stat capability, such as
 * `opendal_capability.stat_with_if_modified_since` for
 * `if_modified_since`; otherwise `opendal_operator_reader_with()` returns
 * `OPENDAL_UNSUPPORTED`.
 *
 * The setter also sets `has_chunk`.
 *
 * @param opts The opendal_reader_options to modify.
 * @param chunk The value to set.
 */
void opendal_reader_options_set_chunk(struct opendal_reader_options *opts, uintptr_t chunk);

/**
 * \brief Set `gap`.
 *
 * The reader reads the whole file as one range, so `gap`, which merges nearby
 * ranges, has no effect.
 *
 * The setter also sets `has_gap`.
 *
 * @param opts The opendal_reader_options to modify.
 * @param gap The value to set.
 */
void opendal_reader_options_set_gap(struct opendal_reader_options *opts, uintptr_t gap);

/**
 * \brief Set `prefetch`.
 *
 * Controls read-ahead during concurrent range reads.
 *
 * Up to `prefetch` finished reads can each free a slot for another range
 * read before OpenDAL collects their results.
 *
 * The default, `0`, disables these extra slots. Reads already submitted
 * under `concurrent` can still finish and wait to be collected.
 *
 * Serial reads collect each result before starting the next read. Higher
 * values can increase memory use.
 *
 * @param opts The opendal_reader_options to modify.
 * @param prefetch The value to set; `0` is the default.
 */
void opendal_reader_options_set_prefetch(struct opendal_reader_options *opts, uintptr_t prefetch);

/**
 * \brief Free the heap memory used by opendal_reader_options.
 *
 * @param opts The opendal_reader_options to free.
 */
void opendal_reader_options_free(struct opendal_reader_options *opts);

/**
 * \brief Construct a heap-allocated opendal_write_options with default values.
 *
 * @return A new opendal_write_options with all options set to their defaults.
 *
 * @see opendal_write_options_free
 */
struct opendal_write_options *opendal_write_options_new(void);

/**
 * \brief Set `append`.
 *
 * Sets append mode for this operation.
 *
 * ### Capability
 *
 * Check `opendal_capability.write_can_append` before using this option.
 *
 * ### Behavior
 *
 * - By default, write operations overwrite existing files
 * - When append is set to true:
 *   - New data will be appended to the end of existing file
 *   - If file doesn't exist, it will be created
 * - If not supported, will return an error
 *
 * This operation allows adding data to existing files instead of overwriting them.
 *
 * @param opts The opendal_write_options to modify.
 * @param append The value to set.
 */
void opendal_write_options_set_append(struct opendal_write_options *opts, bool append);

/**
 * \brief Set `cache_control`.
 *
 * Sets Cache-Control header for this write operation.
 *
 * ### Capability
 *
 * Check `opendal_capability.write_with_cache_control` before using this feature.
 *
 * ### Behavior
 *
 * - If supported, sets Cache-Control as system metadata on the target file
 * - The value should follow HTTP Cache-Control header format
 * - If not supported, the value will be ignored
 *
 * This operation allows controlling caching behavior for the written content.
 *
 * ### Use Cases
 *
 * - Setting browser cache duration
 * - Configuring CDN behavior
 * - Optimizing content delivery
 * - Managing cache invalidation
 *
 * ### References
 *
 * - [MDN Cache-Control](https://developer.mozilla.org/en-US/docs/Web/HTTP/Headers/Cache-Control)
 * - [RFC 7234 Section 5.2](https://tools.ietf.org/html/rfc7234#section-5.2)
 *
 * A non-NULL `cache_control` must point to a readable, nul-terminated UTF-8
 * string. The setter stores it without copying it, so the string must stay valid
 * until a function that takes `opts`, such as `opendal_operator_write_with()`,
 * returns.
 *
 * @param opts The opendal_write_options to modify.
 * @param cache_control The string to borrow; NULL unsets it.
 */
void opendal_write_options_set_cache_control(struct opendal_write_options *opts,
                                             const char *cache_control);

/**
 * \brief Set `content_type`.
 *
 * Sets `Content-Type` header for this write operation.
 *
 * ## Capability
 *
 * Check `opendal_capability.write_with_content_type` before using this feature.
 *
 * ### Behavior
 *
 * - If supported, sets Content-Type as system metadata on the target file
 * - The value should follow MIME type format (e.g. "text/plain", "image/jpeg")
 * - If not supported, the value will be ignored
 *
 * This operation allows specifying the media type of the content being written.
 *
 * A non-NULL `content_type` must point to a readable, nul-terminated UTF-8 string.
 * The setter stores it without copying it, so the string must stay valid until a
 * function that takes `opts`, such as `opendal_operator_write_with()`, returns.
 *
 * @param opts The opendal_write_options to modify.
 * @param content_type The string to borrow; NULL unsets it.
 */
void opendal_write_options_set_content_type(struct opendal_write_options *opts,
                                            const char *content_type);

/**
 * \brief Set `content_disposition`.
 *
 * Sets Content-Disposition header for this write request.
 *
 * ### Capability
 *
 * Check `opendal_capability.write_with_content_disposition` before using this feature.
 *
 * ### Behavior
 *
 * - If supported, sets Content-Disposition as system metadata on the target file
 * - The value should follow HTTP Content-Disposition header format
 * - Common values include:
 *   - `inline` - Content displayed within browser
 *   - `attachment` - Content downloaded as file
 *   - `attachment; filename="example.jpg"` - Downloaded with specified filename
 * - If not supported, the value will be ignored
 *
 * This operation allows controlling how the content should be displayed or downloaded.
 *
 * A non-NULL `content_disposition` must point to a readable, nul-terminated UTF-8
 * string. The setter stores it without copying it, so the string must stay valid
 * until a function that takes `opts`, such as `opendal_operator_write_with()`,
 * returns.
 *
 * @param opts The opendal_write_options to modify.
 * @param content_disposition The string to borrow; NULL unsets it.
 */
void opendal_write_options_set_content_disposition(struct opendal_write_options *opts,
                                                   const char *content_disposition);

/**
 * \brief Set `content_encoding`.
 *
 * Sets Content-Encoding header for this write request.
 *
 * ### Capability
 *
 * Check `opendal_capability.write_with_content_encoding` before using this feature.
 *
 * ### Behavior
 *
 * - If supported, sets Content-Encoding as system metadata on the target file
 * - The value should follow HTTP Content-Encoding header format
 * - Common values include:
 *   - `gzip` - Content encoded using gzip compression
 *   - `deflate` - Content encoded using deflate compression
 *   - `br` - Content encoded using Brotli compression
 *   - `identity` - No encoding applied (default value)
 * - If not supported, the value will be ignored
 *
 * This operation allows specifying the encoding applied to the content being written.
 *
 * A non-NULL `content_encoding` must point to a readable, nul-terminated UTF-8
 * string. The setter stores it without copying it, so the string must stay valid
 * until a function that takes `opts`, such as `opendal_operator_write_with()`,
 * returns.
 *
 * @param opts The opendal_write_options to modify.
 * @param content_encoding The string to borrow; NULL unsets it.
 */
void opendal_write_options_set_content_encoding(struct opendal_write_options *opts,
                                                const char *content_encoding);

/**
 * \brief Set `if_match`.
 *
 * Write only when the file at the write path has this exact ETag.
 *
 * The condition succeeds when the file exists and its ETag equals this
 * value. A file with a different ETag, or a missing file, fails the
 * write with `OPENDAL_CONDITION_NOT_MATCH`. Only concrete
 * ETag values are portable; a wildcard such as `"*"` has no portable
 * meaning here.
 *
 * The operation returns `OPENDAL_UNSUPPORTED` when the
 * service does not advertise `opendal_capability.write_with_if_match`.
 *
 * A non-NULL `if_match` must point to a readable, nul-terminated UTF-8 string. The
 * setter stores it without copying it, so the string must stay valid until a
 * function that takes `opts`, such as `opendal_operator_write_with()`, returns.
 *
 * @param opts The opendal_write_options to modify.
 * @param if_match The string to borrow; NULL unsets it.
 */
void opendal_write_options_set_if_match(struct opendal_write_options *opts, const char *if_match);

/**
 * \brief Set `if_none_match`.
 *
 * Write only when the file at the write path does not have this ETag.
 *
 * With a concrete ETag value, the condition succeeds when the file has
 * a different ETag or does not exist; the write then replaces or
 * creates the file. A file whose ETag equals this value fails the write
 * with `OPENDAL_CONDITION_NOT_MATCH`. Only concrete ETag
 * values are portable; a wildcard such as `"*"` has no portable meaning
 * here.
 *
 * The operation returns `OPENDAL_UNSUPPORTED` when the
 * service does not advertise
 * `opendal_capability.write_with_if_none_match`. Some services, such
 * as `s3`, support `if_not_exists` but not `if_none_match`; use
 * `if_not_exists` when you only need to guard against
 * an existing file.
 *
 * A non-NULL `if_none_match` must point to a readable, nul-terminated UTF-8
 * string. The setter stores it without copying it, so the string must stay valid
 * until a function that takes `opts`, such as `opendal_operator_write_with()`,
 * returns.
 *
 * @param opts The opendal_write_options to modify.
 * @param if_none_match The string to borrow; NULL unsets it.
 */
void opendal_write_options_set_if_none_match(struct opendal_write_options *opts,
                                             const char *if_none_match);

/**
 * \brief Set `if_not_exists`.
 *
 * Write only when no file exists at the write path.
 *
 * The condition succeeds when the path is empty, so the write creates
 * the file. An existing file fails the write with
 * `OPENDAL_CONDITION_NOT_MATCH`.
 *
 * The operation returns `OPENDAL_UNSUPPORTED` when the
 * service does not advertise
 * `opendal_capability.write_with_if_not_exists`.
 *
 * @param opts The opendal_write_options to modify.
 * @param if_not_exists The value to set.
 */
void opendal_write_options_set_if_not_exists(struct opendal_write_options *opts,
                                             bool if_not_exists);

/**
 * \brief Set `concurrent`.
 *
 * Sets concurrent write operations for this writer.
 *
 * ## Behavior
 *
 * - By default, OpenDAL writes files sequentially
 * - `0` has the same behavior as `1`
 * - When concurrent is greater than `1`:
 *   - Multiple write operations can execute in parallel
 *   - Write operations return immediately without waiting if tasks space are available
 *   - Close operation ensures all writes complete in order
 *   - Memory usage increases with concurrency level
 * - If not supported, falls back to sequential writes
 *
 * `opendal_operator_write_with()` without `chunk` passes the whole buffer to the
 * service writer as one write. A service that splits the buffer internally, such
 * as `fs` with `direct_io` on Linux, can write the parts concurrently.
 *
 * This feature significantly improves performance when:
 * - Writing large files
 * - Network latency is high
 * - Storage service supports concurrent uploads like multipart uploads
 *
 * ## Performance Impact
 *
 * Setting appropriate concurrency can:
 * - Increase write throughput
 * - Reduce total write time
 * - Better utilize available bandwidth
 * - Trade memory for performance
 *
 * @param opts The opendal_write_options to modify.
 * @param concurrent The value to set; `0` is the default.
 */
void opendal_write_options_set_concurrent(struct opendal_write_options *opts, uintptr_t concurrent);

/**
 * \brief Set `chunk`.
 *
 * Sets chunk size for buffered writes.
 *
 * ### Capability
 *
 * Check `opendal_capability.write_multi_min_size` and
 * `opendal_capability.write_multi_max_size` for size limits.
 *
 * ### Behavior
 *
 * - By default, OpenDAL buffers data until it reaches the service's
 *   `opendal_capability.write_multi_min_size` and then writes everything
 *   buffered at once; a service without that minimum receives each write
 *   as it arrives
 * - `0` has the same behavior as leaving it unset
 * - When chunk size is set:
 *   - Data will be buffered until reaching chunk size
 *   - Each chunk reaches the service writer as one write; a service may
 *     add requests, such as the ones that start and complete an S3
 *     multipart upload
 *   - Last chunk may be smaller than chunk size
 * - Important considerations:
 *   - Some services require minimum chunk sizes, so OpenDAL raises a chunk
 *     size below `opendal_capability.write_multi_min_size` to that minimum
 *     and lowers one above `opendal_capability.write_multi_max_size` to
 *     that maximum
 *   - Smaller chunks increase API calls and costs
 *   - Larger chunks increase memory usage, but improve performance and reduce costs
 *
 * ### Performance Impact
 *
 * Setting appropriate chunk size can:
 * - Reduce number of API calls
 * - Improve overall throughput
 * - Lower operation costs
 * - Better utilize network bandwidth
 *
 * The setter also sets `has_chunk`.
 *
 * @param opts The opendal_write_options to modify.
 * @param chunk The value to set.
 */
void opendal_write_options_set_chunk(struct opendal_write_options *opts, uintptr_t chunk);

/**
 * \brief Set `user_metadata`.
 *
 * Sets user metadata for this write request.
 *
 * ### Capability
 *
 * Check `opendal_capability.write_with_user_metadata` before using this feature.
 *
 * ### Behavior
 *
 * - If supported, the user metadata will be attached to the object during write
 * - Accepts key-value pairs where both key and value are strings
 * - Some services, such as `s3`, return keys in lowercase
 * - Services may have limitations for user metadata, for example:
 *   - Key length is typically limited (e.g., 1024 bytes)
 *   - Value length is typically limited (e.g., 4096 bytes)
 *   - Total metadata size might be limited
 *   - Some characters might be forbidden in keys
 * - If not supported, the metadata will be ignored
 *
 * User metadata provides a way to attach custom metadata to objects during write operations.
 * When the service exposes user metadata, `opendal_metadata_get_user_metadata()`
 * on the result of a later `opendal_operator_stat()` returns it.
 *
 * The setter stores `pairs` without copying the pairs or their strings, so they
 * must stay valid until a function that takes `opts`, such as
 * `opendal_operator_write_with()`, returns. A pair whose `key` or `value` is NULL
 * is skipped, and a later pair replaces an earlier pair with the same key.
 *
 * @param opts The opendal_write_options to modify.
 * @param pairs The pairs to borrow; NULL unsets it.
 * @param len The number of pairs at `pairs`; `0` unsets it.
 */
void opendal_write_options_set_user_metadata(struct opendal_write_options *opts,
                                             const struct opendal_write_user_metadata_pair *pairs,
                                             uintptr_t len);

/**
 * \brief Free the heap memory used by opendal_write_options.
 *
 * @param opts The opendal_write_options to free.
 */
void opendal_write_options_free(struct opendal_write_options *opts);

/**
 * \brief Construct a heap-allocated opendal_copy_options with default values.
 *
 * @return A new opendal_copy_options with all options set to their defaults.
 *
 * @see opendal_copy_options_free
 */
struct opendal_copy_options *opendal_copy_options_new(void);

/**
 * \brief Set `if_not_exists`.
 *
 * Copy only when no file exists at the destination path.
 *
 * The condition succeeds when the destination path is empty, so the
 * copy creates the destination file. An existing destination file fails
 * the copy with `OPENDAL_CONDITION_NOT_MATCH`.
 *
 * The operation returns `OPENDAL_UNSUPPORTED` when the
 * service does not advertise
 * `opendal_capability.copy_with_if_not_exists`.
 *
 * @param opts The opendal_copy_options to modify.
 * @param if_not_exists The value to set.
 */
void opendal_copy_options_set_if_not_exists(struct opendal_copy_options *opts, bool if_not_exists);

/**
 * \brief Set `if_match`.
 *
 * Copy only when the destination file has this exact ETag.
 *
 * The condition succeeds when the destination file exists and its ETag
 * equals this value. A destination file with a different ETag, or a
 * missing destination file, fails the copy with
 * `OPENDAL_CONDITION_NOT_MATCH`. Only concrete ETag values
 * are portable; a wildcard such as `"*"` has no portable meaning here.
 *
 * The operation returns `OPENDAL_UNSUPPORTED` when the
 * service does not advertise `opendal_capability.copy_with_if_match`.
 *
 * A non-NULL `if_match` must point to a readable, nul-terminated UTF-8 string. The
 * setter stores it without copying it, so the string must stay valid until a
 * function that takes `opts`, such as `opendal_operator_copy_with()`, returns.
 *
 * @param opts The opendal_copy_options to modify.
 * @param if_match The string to borrow; NULL unsets it.
 */
void opendal_copy_options_set_if_match(struct opendal_copy_options *opts, const char *if_match);

/**
 * \brief Set `source_version`.
 *
 * Copy from a specific source file version.
 *
 * This selects which stored version of the source the copy reads; it is
 * not a condition on the destination file. Destination behavior follows
 * normal copy semantics.
 *
 * Check `opendal_capability.copy_with_source_version` before using
 * this option.
 *
 * A non-NULL `source_version` must point to a readable, nul-terminated UTF-8
 * string. The setter stores it without copying it, so the string must stay valid
 * until a function that takes `opts`, such as `opendal_operator_copy_with()`,
 * returns.
 *
 * @param opts The opendal_copy_options to modify.
 * @param source_version The string to borrow; NULL unsets it.
 */
void opendal_copy_options_set_source_version(struct opendal_copy_options *opts,
                                             const char *source_version);

/**
 * \brief Set `source_content_length_hint`.
 *
 * Asserted complete content length of the source object.
 *
 * OpenDAL may trust this value without reading source metadata. It can use
 * the value to plan copied ranges. An incorrect value can therefore cause
 * incomplete copy planning or failed requests. For example, on `s3` with `chunk`
 * set, OpenDAL clamps `chunk` to `opendal_capability.copy_multi_min_size` and
 * `opendal_capability.copy_multi_max_size` to determine the effective part size.
 * OpenDAL plans multipart ranges from the hint when it is at least that size.
 * With a hint below the source length, the multipart copy can succeed with
 * only that many bytes at the destination. A hint above the source length
 * fails the multipart copy. With a hint below the effective part size, `s3`
 * attempts a whole-object copy in one request. The `fs` service ignores the hint.
 *
 * This option does not pin the source object or protect the copy from a
 * concurrent source change. Set it only when the caller can guarantee that
 * the value describes the object that the service will copy, for example by
 * selecting an immutable `source_version`. Otherwise omit it if the
 * source can change.
 *
 * The setter also sets `has_source_content_length_hint`.
 *
 * @param opts The opendal_copy_options to modify.
 * @param source_content_length_hint The value to set.
 */
void opendal_copy_options_set_source_content_length_hint(struct opendal_copy_options *opts,
                                                         uint64_t source_content_length_hint);

/**
 * \brief Set `concurrent`.
 *
 * Sets concurrent copy operations for `opendal_operator_copy_with()` and for
 * the copier from `opendal_operator_copier_with()`.
 *
 * This is a best-effort execution option. Services that cannot split copy
 * into concurrent server-side tasks can ignore it. `0` has the same
 * behavior as `1`.
 *
 * @param opts The opendal_copy_options to modify.
 * @param concurrent The value to set; `0` is the default.
 */
void opendal_copy_options_set_concurrent(struct opendal_copy_options *opts, uintptr_t concurrent);

/**
 * \brief Set `chunk`.
 *
 * Sets chunk size for segmented copy operations.
 *
 * ### Capability
 *
 * Check `opendal_capability.copy_can_multi`,
 * `opendal_capability.copy_multi_min_size` and
 * `opendal_capability.copy_multi_max_size` before using this feature.
 *
 * This is a best-effort execution option. Services that support
 * server-side segmented copy can use it as the target size for each copy
 * step. Services that cannot split copy operations can ignore it.
 * `0` has the same behavior as leaving it unset.
 *
 * The setter also sets `has_chunk`.
 *
 * @param opts The opendal_copy_options to modify.
 * @param chunk The value to set.
 */
void opendal_copy_options_set_chunk(struct opendal_copy_options *opts, uintptr_t chunk);

/**
 * \brief Free the heap memory used by opendal_copy_options.
 *
 * @param opts The opendal_copy_options to free.
 */
void opendal_copy_options_free(struct opendal_copy_options *opts);

/**
 * \brief Construct a heap-allocated opendal_operator_options
 *
 * @return An empty opendal_operator_option, which could be set by
 * opendal_operator_option_set().
 *
 * @see opendal_operator_option_set
 */
struct opendal_operator_options *opendal_operator_options_new(void);

/**
 * \brief Set a Key-Value pair inside opendal_operator_options
 *
 * # Safety
 *
 * This function is unsafe because it dereferences and casts the raw pointers
 * Make sure the pointer of `key` and `value` point to a valid string.
 *
 * # Example
 *
 * ```C
 * opendal_operator_options *options = opendal_operator_options_new();
 * opendal_operator_options_set(options, "root", "/myroot");
 *
 * // .. use your opendal_operator_options
 *
 * opendal_operator_options_free(options);
 * ```
 */
void opendal_operator_options_set(struct opendal_operator_options *opts,
                                  const char *key,
                                  const char *value);

/**
 * \brief Free the allocated memory used by [`opendal_operator_options`]
 */
void opendal_operator_options_free(struct opendal_operator_options *ptr);

/**
 * \brief Path of entry.
 *
 * Path is relative to operator's root. Only valid in current operator.
 *
 * \note Free the returned string with opendal_string_free()
 */
char *opendal_entry_path(const struct opendal_entry *self);

/**
 * \brief Name of entry.
 *
 * Name is the last segment of path.
 * If this entry is a dir, `Name` MUST endswith `/`
 * Otherwise, `Name` MUST NOT endswith `/`.
 *
 * \note Free the returned string with opendal_string_free()
 */
char *opendal_entry_name(const struct opendal_entry *self);

/**
 * \brief Return the metadata associated with this entry.
 *
 * The returned metadata is heap-allocated and must be freed
 * by the caller via opendal_metadata_free().
 */
struct opendal_metadata *opendal_entry_metadata(const struct opendal_entry *self);

/**
 * \brief Frees the heap memory used by the opendal_list_entry
 */
void opendal_entry_free(struct opendal_entry *ptr);

/**
 * \brief Read data from the reader into `buf` and write the number of bytes read to `*size`.
 *
 * At EOF, writes `0` to `*size` and returns NULL. On failure, writes `0` to `*size`
 * and returns an `opendal_error *`.
 */
struct opendal_error *opendal_reader_read(struct opendal_reader *self,
                                          uint8_t *buf,
                                          uintptr_t len,
                                          uintptr_t *size);

/**
 * \brief Read data from the reader into `buf`, supporting cancellation via `cancel`.
 *
 * Pass NULL for `cancel` to run without cancellation. At EOF, writes `0` to
 * `*size` and returns NULL. On cancellation or failure, writes `0` to `*size`
 * and returns an `opendal_error *` (`OPENDAL_CANCELLED` on cancellation).
 */
struct opendal_error *opendal_reader_read_with_cancel(struct opendal_reader *self,
                                                      uint8_t *buf,
                                                      uintptr_t len,
                                                      const struct opendal_cancel_token *cancel,
                                                      uintptr_t *size);

/**
 * \brief Seek to an offset, in bytes, in a stream, and write the new position to `*pos`.
 *
 * On failure, writes `0` to `*pos` and returns an `opendal_error *`.
 */
struct opendal_error *opendal_reader_seek(struct opendal_reader *self,
                                          int64_t offset,
                                          int32_t whence,
                                          uint64_t *pos);

/**
 * \brief Seek to an offset, in bytes, in a stream, supporting cancellation via `cancel`.
 *
 * Pass NULL for `cancel` to run without cancellation. On cancellation or failure,
 * writes `0` to `*pos` and returns an `opendal_error *` (`OPENDAL_CANCELLED` on
 * cancellation).
 */
struct opendal_error *opendal_reader_seek_with_cancel(struct opendal_reader *self,
                                                      int64_t offset,
                                                      int32_t whence,
                                                      const struct opendal_cancel_token *cancel,
                                                      uint64_t *pos);

/**
 * \brief Frees the heap memory used by the opendal_reader.
 */
void opendal_reader_free(struct opendal_reader *ptr);

/**
 * \brief Write data to the writer and write the number of bytes written to `*size`.
 *
 * On failure, writes `0` to `*size` and returns an `opendal_error *`.
 */
struct opendal_error *opendal_writer_write(struct opendal_writer *self,
                                           const struct opendal_bytes *bytes,
                                           uintptr_t *size);

/**
 * \brief Write data to the writer, supporting cancellation via `cancel`.
 *
 * Pass NULL for `cancel` to run without cancellation. On cancellation or failure,
 * writes `0` to `*size` and returns an `opendal_error *` (`OPENDAL_CANCELLED` on
 * cancellation).
 *
 * If cancelled mid-flight, the backend may already have accepted part or all of
 * the write; release the handle with `opendal_writer_free` and start a new writer
 * instead of continuing to write or close, which can duplicate or corrupt data on
 * streaming or append backends.
 */
struct opendal_error *opendal_writer_write_with_cancel(struct opendal_writer *self,
                                                       const struct opendal_bytes *bytes,
                                                       const struct opendal_cancel_token *cancel,
                                                       uintptr_t *size);

/**
 * \brief Close the writer and make sure all data have been stored.
 */
struct opendal_error *opendal_writer_close(struct opendal_writer *ptr);

/**
 * \brief Close the writer and write the written object's metadata to `*meta`.
 *
 * Like `opendal_writer_close`, but on success writes the metadata of the
 * written object (e.g. etag, version, last modified) to `*meta` instead of discarding it.
 *
 * @param ptr The opendal_writer to close
 * @param meta Output pointer receiving the allocated `opendal_metadata *` on success, or NULL on failure
 * @return NULL on success, or an `opendal_error *` on failure.
 *
 * \note The returned metadata must be freed with opendal_metadata_free().
 */
struct opendal_error *opendal_writer_close_with_metadata(struct opendal_writer *ptr,
                                                         struct opendal_metadata **meta);

/**
 * \brief Close the writer, supporting cancellation via `cancel` and optional metadata output.
 *
 * Pass NULL for `cancel` to run without cancellation. Pass NULL for `meta` to
 * discard the written object's metadata; when non-null, `*meta` receives the
 * allocated `opendal_metadata *` on success or NULL on cancellation or failure.
 *
 * If cancelled mid-flight, the finalization state on the backend is unknown;
 * release the handle with `opendal_writer_free` and start a new writer instead of
 * continuing to write or close, which can duplicate or corrupt data on streaming
 * or append backends.
 *
 * @param ptr The opendal_writer to close (NULL is a no-op returning NULL)
 * @param cancel Optional cancel token, or NULL
 * @param meta Optional output pointer for the written object's metadata, or NULL
 * @return NULL on success, or an `opendal_error *` on cancellation or failure.
 */
struct opendal_error *opendal_writer_close_with_cancel(struct opendal_writer *ptr,
                                                       const struct opendal_cancel_token *cancel,
                                                       struct opendal_metadata **meta);

/**
 * \brief Frees the heap memory used by the opendal_writer.
 */
void opendal_writer_free(struct opendal_writer *ptr);

/**
 * \brief Perform one step of the copy operation.
 *
 * One step performs one backend-defined unit of work: typically one chunk for
 * backends that copy in multiple requests, or the entire copy for backends that
 * only support single-request copy.
 *
 * Writes the number of bytes copied in this step to `*size` (best-effort; may be 0
 * when the backend advances without a reliable byte delta) and whether more steps
 * remain to `*has_next`. When `*has_next` is true the caller should call this
 * function again to continue the copy. When `*has_next` is false and the returned
 * error is NULL the copy has completed. On failure, writes `0` to `*size` and
 * `false` to `*has_next`, and returns an `opendal_error *`.
 *
 * @see opendal_operator_copier()
 */
struct opendal_error *opendal_copier_next(struct opendal_copier *self,
                                          uintptr_t *size,
                                          bool *has_next);

/**
 * \brief Perform one step of the copy operation, supporting cancellation via `cancel`.
 *
 * Pass NULL for `cancel` to run without cancellation. On cancellation, writes `0`
 * to `*size` and `false` to `*has_next`, returns `OPENDAL_CANCELLED`, and preserves
 * the copier so the caller can resume, abort, or free it cleanly.
 */
struct opendal_error *opendal_copier_next_with_cancel(struct opendal_copier *self,
                                                      const struct opendal_cancel_token *cancel,
                                                      uintptr_t *size,
                                                      bool *has_next);

/**
 * \brief Abort the pending copy operation.
 *
 * Returns NULL if the abort succeeds, otherwise it contains the error code and
 * error message.
 */
struct opendal_error *opendal_copier_abort(struct opendal_copier *self);

/**
 * \brief Abort the pending copy operation, supporting cancellation via `cancel`.
 *
 * Pass NULL for `cancel` to run without cancellation. If cancelled mid-flight,
 * returns `OPENDAL_CANCELLED` and preserves the copier so the caller can retry
 * the abort with a fresh cancel token (or NULL) or free it cleanly.
 */
struct opendal_error *opendal_copier_abort_with_cancel(struct opendal_copier *self,
                                                       const struct opendal_cancel_token *cancel);

/**
 * \brief Free the heap memory used by the opendal_copier.
 */
void opendal_copier_free(struct opendal_copier *ptr);

/**
 * \brief Submit `path` for deletion.
 *
 * Call `opendal_deleter_flush` to complete any pending deletions.
 *
 * @param path The path to delete
 * @return NULL on success, or an `opendal_error *` on failure.
 *
 * # Safety
 *
 * * The memory pointed to by `path` must contain a valid nul terminator at the
 *   end of the string.
 *
 * # Panic
 *
 * * If the `path` points to NULL, this function panics
 */
struct opendal_error *opendal_deleter_delete(struct opendal_deleter *self, const char *path);

/**
 * \brief Submit multiple paths for deletion in one call.
 *
 * All paths use default options. Use `opendal_deleter_delete_with` for
 * per-path options. Submission stops at the first error. Earlier paths may
 * already have been deleted. Call `opendal_deleter_flush` to complete any
 * pending deletions.
 *
 * @param paths The paths to delete
 * @param paths_len The number of paths in `paths`
 * @return NULL on success, or an `opendal_error *` on failure.
 *
 * # Safety
 *
 * * When `paths_len` is greater than zero, `paths` must point to an array of
 *   `paths_len` pointers.
 * * Every pointer in `paths` must point to a string with a valid nul
 *   terminator.
 *
 * # Panic
 *
 * * If `paths` or any pointer in `paths` is NULL when `paths_len` is greater
 *   than zero, this function panics.
 */
struct opendal_error *opendal_deleter_delete_many(struct opendal_deleter *self,
                                                  const char *const *paths,
                                                  uintptr_t paths_len);

/**
 * \brief Submit multiple paths for deletion in one call, supporting cancellation via `cancel`.
 *
 * Pass NULL for `cancel` to run without cancellation.
 *
 * @param paths The paths to delete
 * @param paths_len The number of paths in `paths`
 * @param cancel Optional cancel token, or NULL
 * @return NULL on success, or an `opendal_error *` on cancellation or failure.
 */
struct opendal_error *opendal_deleter_delete_many_with_cancel(struct opendal_deleter *self,
                                                              const char *const *paths,
                                                              uintptr_t paths_len,
                                                              const struct opendal_cancel_token *cancel);

/**
 * \brief Submit `path` for deletion with per-path options.
 *
 * @param path The path to delete
 * @param opts The options for this path, or NULL to use defaults
 * @see opendal_delete_options
 * @return NULL on success, or an `opendal_error *` on failure.
 *
 * # Safety
 *
 * * The memory pointed to by `path` must contain a valid nul terminator at the
 *   end of the string.
 * * If `opts` is not NULL, each non-NULL string member of `*opts` must point to a
 *   readable, nul-terminated C string until this function returns. A string that is
 *   not valid UTF-8 makes this function panic. `opendal_delete_options_set_version`
 *   stores a copy of its string, which meets this.
 *
 * # Panic
 *
 * * If the `path` points to NULL, this function panics
 */
struct opendal_error *opendal_deleter_delete_with(struct opendal_deleter *self,
                                                  const char *path,
                                                  const struct opendal_delete_options *opts);

/**
 * \brief Submit `path` for deletion with per-path options, supporting cancellation via `cancel`.
 *
 * Pass NULL for `opts` to use defaults, and NULL for `cancel` to run without cancellation.
 *
 * @param path The path to delete
 * @param opts The options for this path, or NULL to use defaults
 * @param cancel Optional cancel token, or NULL
 * @return NULL on success, or an `opendal_error *` on cancellation or failure.
 *
 * # Safety
 *
 * * If `opts` is not NULL, each non-NULL string member of `*opts` must point to a
 *   readable, nul-terminated C string until this function returns. A string that is
 *   not valid UTF-8 makes this function panic. `opendal_delete_options_set_version`
 *   stores a copy of its string, which meets this.
 */
struct opendal_error *opendal_deleter_delete_with_cancel(struct opendal_deleter *self,
                                                         const char *path,
                                                         const struct opendal_delete_options *opts,
                                                         const struct opendal_cancel_token *cancel);

/**
 * \brief Complete pending deletions and keep the deleter usable.
 *
 * Call this before freeing the handle to complete the deletions. If a batch
 * flush fails, pending paths remain queued for a retry.
 *
 * @return NULL on success, or an `opendal_error *` on failure.
 */
struct opendal_error *opendal_deleter_flush(struct opendal_deleter *self);

/**
 * \brief Complete pending deletions and keep the deleter usable, supporting cancellation via `cancel`.
 *
 * Pass NULL for `cancel` to run without cancellation.
 *
 * @param cancel Optional cancel token, or NULL
 * @return NULL on success, or an `opendal_error *` on cancellation or failure.
 */
struct opendal_error *opendal_deleter_flush_with_cancel(struct opendal_deleter *self,
                                                        const struct opendal_cancel_token *cancel);

/**
 * \brief Free the heap memory used by the opendal_deleter.
 *
 * Freeing a deleter drops the queued paths that were never flushed: call
 * `opendal_deleter_flush` first unless you mean to discard them.
 */
void opendal_deleter_free(struct opendal_deleter *ptr);

#ifdef __cplusplus
}  // extern "C"
#endif  // __cplusplus

#endif  /* _OPENDAL_H */
