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

#include "test_framework.h"

#include <memory>
#include <utility>

// Test: Basic check operation
void test_check(opendal_test_context* ctx)
{
    // Get operator capabilities first
    opendal_operator_info* info = opendal_operator_info_new(ctx->config->operator_instance);
    OPENDAL_ASSERT_NOT_NULL(info, "Should be able to get operator info");

    opendal_capability cap;
    opendal_operator_info_get_capability(info, &cap, sizeof(cap));

    if (opendal_capability_has(&cap, OPENDAL_CAP_LIST)) {
        // Only perform the standard check if list operations are supported
        opendal_error* error = opendal_operator_check(ctx->config->operator_instance);
        OPENDAL_ASSERT_NO_ERROR(error, "Check operation should succeed");
    } else {
        // For KV adapters that don't support list, the operator creation itself is
        // the check If we got here, the operator is working properly
        printf("Note: Skipping list-based check for KV adapter\n");
    }

    opendal_operator_info_free(info);
}

// Test: Basic write and read operation
void test_write_read(opendal_test_context* ctx)
{
    const char* path = "test_write_read.txt";
    const char* content = "Hello, OpenDAL!";

    // Write data
    opendal_bytes data;
    data.data = (uint8_t*)content;
    data.len = strlen(content);
    data.capacity = strlen(content);

    opendal_error* error = opendal_operator_write(ctx->config->operator_instance, path, &data);
    OPENDAL_ASSERT_NO_ERROR(error, "Write operation should succeed");

    // Read data back
    opendal_bytes read_data;
    error = opendal_operator_read(ctx->config->operator_instance, path, &read_data);
    OPENDAL_ASSERT_NO_ERROR(error, "Read operation should succeed");
    OPENDAL_ASSERT_EQ(strlen(content), read_data.len,
        "Read data length should match written data");

    // Verify content
    OPENDAL_ASSERT(memcmp(content, read_data.data, read_data.len) == 0,
        "Read content should match written content");

    // Cleanup
    opendal_bytes_free(&read_data);
    opendal_operator_delete(ctx->config->operator_instance, path);
}

void test_write_with_cache_control(opendal_test_context* ctx)
{
    const auto* op = ctx->config->operator_instance;
    const char* requested = "max-age=60";
    uint8_t content[] = { 'h', 'e', 'l', 'l', 'o' };
    const opendal_bytes data = { content, sizeof(content), sizeof(content) };
    const std::unique_ptr<opendal_write_options, decltype(&opendal_write_options_free)> opts(
        opendal_write_options_new(), opendal_write_options_free);
    opendal_write_options_set_cache_control(opts.get(), requested);

    std::unique_ptr<char, decltype(&opendal_string_free)> reported(nullptr, opendal_string_free);
    for (bool with_option : { true, false }) {
        const char* path = with_option ? "test_cache_requested.bin" : "test_cache_default.bin";
        OPENDAL_ASSERT_NO_ERROR(opendal_operator_write_with(op, path, &data, with_option ? opts.get() : nullptr),
            "Write should succeed with best-effort options or defaults");

        opendal_metadata* raw_meta = nullptr;
        OPENDAL_ASSERT_NO_ERROR(opendal_operator_stat(op, path, &raw_meta), "Stat should succeed");
        const std::unique_ptr<opendal_metadata, decltype(&opendal_metadata_free)> meta(raw_meta, opendal_metadata_free);
        OPENDAL_ASSERT_NOT_NULL(meta.get(), "Stat should return metadata");
        OPENDAL_ASSERT(opendal_metadata_is_file(meta.get()), "Stat should report a file");
        OPENDAL_ASSERT_EQ(sizeof(content), opendal_metadata_content_length(meta.get()), "Stat should report the written size");
        std::unique_ptr<char, decltype(&opendal_string_free)> actual(opendal_metadata_cache_control(meta.get()), opendal_string_free);

        opendal_bytes read_data = {};
        OPENDAL_ASSERT_NO_ERROR(opendal_operator_read(op, path, &read_data), "Read should succeed");
        const bool same_bytes = read_data.len == sizeof(content) && read_data.data != nullptr
            && memcmp(content, read_data.data, sizeof(content)) == 0;
        opendal_bytes_free(&read_data);
        OPENDAL_ASSERT_NO_ERROR(opendal_operator_delete(op, path), "Cleanup should succeed");
        OPENDAL_ASSERT(same_bytes, "Read should return the written bytes");

        if (with_option) {
            if (strcmp(ctx->config->scheme, "memory") == 0) {
                OPENDAL_ASSERT_NOT_NULL(actual.get(), "Memory should persist cache control");
                OPENDAL_ASSERT_STR_EQ(requested, actual.get(), "Memory should return the requested value");
                return;
            }
            if (!actual || strcmp(requested, actual.get()) == 0) {
                return;
            }
            // Compare with a default write to an equivalent object in this fixture.
            reported = std::move(actual);
        } else {
            OPENDAL_ASSERT_NOT_NULL(actual.get(), "The control object should report the service default");
            OPENDAL_ASSERT_STR_EQ(actual.get(), reported.get(), "Stat should report the service default");
        }
    }
}

// Test: Exists operation
void test_exists(opendal_test_context* ctx)
{
    const char* path = "test_exists.txt";
    const char* content = "test";

    // File should not exist initially
    bool exists = false;
    opendal_error* error = opendal_operator_exists(ctx->config->operator_instance, path, &exists);
    OPENDAL_ASSERT_NO_ERROR(error, "Exists operation should succeed");
    OPENDAL_ASSERT(!exists, "File should not exist initially");

    // Write file
    opendal_bytes data;
    data.data = (uint8_t*)content;
    data.len = strlen(content);
    data.capacity = strlen(content);

    error = opendal_operator_write(ctx->config->operator_instance, path, &data);
    OPENDAL_ASSERT_NO_ERROR(error, "Write operation should succeed");

    // File should exist now
    error = opendal_operator_exists(ctx->config->operator_instance, path, &exists);
    OPENDAL_ASSERT_NO_ERROR(error, "Exists operation should succeed");
    OPENDAL_ASSERT(exists, "File should exist after write");

    // Cleanup
    opendal_operator_delete(ctx->config->operator_instance, path);
}

// Test: Stat operation
void test_stat(opendal_test_context* ctx)
{
    const char* path = "test_stat.txt";
    const char* content = "Hello, World!";

    // Write file
    opendal_bytes data;
    data.data = (uint8_t*)content;
    data.len = strlen(content);
    data.capacity = strlen(content);

    opendal_error* error = opendal_operator_write(ctx->config->operator_instance, path, &data);
    OPENDAL_ASSERT_NO_ERROR(error, "Write operation should succeed");

    // Stat file
    opendal_metadata* meta = NULL;
    error = opendal_operator_stat(ctx->config->operator_instance, path, &meta);
    OPENDAL_ASSERT_NO_ERROR(error, "Stat operation should succeed");
    OPENDAL_ASSERT_NOT_NULL(meta, "Metadata should not be null");

    // Check file properties
    OPENDAL_ASSERT(opendal_metadata_is_file(meta),
        "Should be identified as file");
    OPENDAL_ASSERT(!opendal_metadata_is_dir(meta),
        "Should not be identified as directory");
    OPENDAL_ASSERT_EQ(strlen(content),
        opendal_metadata_content_length(meta),
        "Content length should match");

    // Cleanup
    opendal_metadata_free(meta);
    opendal_operator_delete(ctx->config->operator_instance, path);
}

// Test: Delete operation
void test_delete(opendal_test_context* ctx)
{
    const char* path = "test_delete.txt";
    const char* content = "to be deleted";

    // Write file
    opendal_bytes data;
    data.data = (uint8_t*)content;
    data.len = strlen(content);
    data.capacity = strlen(content);

    opendal_error* error = opendal_operator_write(ctx->config->operator_instance, path, &data);
    OPENDAL_ASSERT_NO_ERROR(error, "Write operation should succeed");

    // Verify file exists
    bool exists = false;
    error = opendal_operator_exists(ctx->config->operator_instance, path, &exists);
    OPENDAL_ASSERT_NO_ERROR(error,
        "Exists operation should succeed");
    OPENDAL_ASSERT(exists, "File should exist before deletion");

    // Delete file
    error = opendal_operator_delete(ctx->config->operator_instance, path);
    OPENDAL_ASSERT_NO_ERROR(error, "Delete operation should succeed");

    // Verify file no longer exists
    error = opendal_operator_exists(ctx->config->operator_instance, path, &exists);
    OPENDAL_ASSERT_NO_ERROR(error,
        "Exists operation should succeed");
    OPENDAL_ASSERT(!exists, "File should not exist after deletion");

    // Delete should be idempotent
    error = opendal_operator_delete(ctx->config->operator_instance, path);
    OPENDAL_ASSERT_NO_ERROR(error, "Delete operation should be idempotent");
}

void test_deleter(opendal_test_context* ctx)
{
    const auto* op = ctx->config->operator_instance;
    const char* paths[] = { "test_deleter_a.txt", "test_deleter_b.txt" };
    uint8_t content[] = { 'x' };
    opendal_bytes data = { content, sizeof(content), sizeof(content) };
    for (const auto* path : paths) {
        OPENDAL_ASSERT_NO_ERROR(opendal_operator_write(op, path, &data), "Write should succeed");
    }

    opendal_deleter* raw = nullptr;
    OPENDAL_ASSERT_NO_ERROR(opendal_operator_deleter(op, &raw), "Create deleter should succeed");
    OPENDAL_ASSERT_NOT_NULL(raw, "Deleter should not be null");
    const std::unique_ptr<opendal_deleter, decltype(&opendal_deleter_free)> deleter(raw, opendal_deleter_free);
    OPENDAL_ASSERT_NO_ERROR(opendal_deleter_delete_many(deleter.get(), nullptr, 0), "An empty batch should succeed");
    OPENDAL_ASSERT_NO_ERROR(opendal_deleter_delete_many(deleter.get(), paths, 2), "Delete many should succeed");
    OPENDAL_ASSERT_NO_ERROR(opendal_deleter_flush(deleter.get()), "Flush should succeed");

    for (const auto* path : paths) {
        bool exists = true;
        OPENDAL_ASSERT_NO_ERROR(opendal_operator_exists(op, path, &exists), "Exists should succeed");
        OPENDAL_ASSERT(!exists, "Flushed path should be gone");
    }
}

// Test: Create directory operation
void test_create_dir(opendal_test_context* ctx)
{
    const char* dir_path = "test_dir/";

    // Create directory
    opendal_error* error = opendal_operator_create_dir(ctx->config->operator_instance, dir_path);
    OPENDAL_ASSERT_NO_ERROR(error, "Create dir operation should succeed");

    // Verify directory exists
    bool exists = false;
    error = opendal_operator_exists(ctx->config->operator_instance, dir_path, &exists);
    OPENDAL_ASSERT_NO_ERROR(error, "Exists operation should succeed");
    OPENDAL_ASSERT(exists, "Directory should exist after creation");

    // Stat directory
    opendal_metadata* meta = NULL;
    error = opendal_operator_stat(ctx->config->operator_instance, dir_path, &meta);
    OPENDAL_ASSERT_NO_ERROR(error, "Stat operation should succeed");
    OPENDAL_ASSERT(opendal_metadata_is_dir(meta),
        "Should be identified as directory");
    OPENDAL_ASSERT(!opendal_metadata_is_file(meta),
        "Should not be identified as file");

    // Cleanup
    opendal_metadata_free(meta);
    opendal_operator_delete(ctx->config->operator_instance, dir_path);
}

// Define the basic test suite
opendal_test_case basic_tests[] = {
    { "check", test_check, NO_CAPABILITY },
    { "write_read", test_write_read, make_capability_read_write() },
    { "write_with_cache_control", test_write_with_cache_control, [] {
         auto cap = make_capability_write_delete();
         cap.read = true;
         cap.stat = true;
         return cap;
     }() },
    { "exists", test_exists, make_capability_write() },
    { "stat", test_stat, make_capability_write_stat() },
    { "delete", test_delete, make_capability_write_delete() },
    { "deleter", test_deleter, make_capability_write_delete() },
    { "create_dir", test_create_dir, make_capability_create_dir() },
};

opendal_test_suite basic_suite = {
    "Basic Operations", // name
    basic_tests, // tests
    sizeof(basic_tests) / sizeof(basic_tests[0]) // test_count
};
