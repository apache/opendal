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

#include "gtest/gtest.h"
#include <cstdint>
#include <string>
#include <type_traits>

extern "C" {
#include "opendal.h"
}

#define ASSERT_SIGNATURE(fn, type) \
    static_assert(std::is_same<decltype(&fn), type>::value, #fn " changed its signature")

ASSERT_SIGNATURE(opendal_reader_options_new, struct opendal_reader_options* (*)(void));
ASSERT_SIGNATURE(opendal_reader_options_free, void (*)(struct opendal_reader_options*));
ASSERT_SIGNATURE(opendal_reader_options_set_version,
    void (*)(struct opendal_reader_options*, const char*));
ASSERT_SIGNATURE(opendal_reader_options_set_if_match,
    void (*)(struct opendal_reader_options*, const char*));
ASSERT_SIGNATURE(opendal_reader_options_set_if_none_match,
    void (*)(struct opendal_reader_options*, const char*));
ASSERT_SIGNATURE(opendal_reader_options_set_if_version_match,
    void (*)(struct opendal_reader_options*, const char*));
ASSERT_SIGNATURE(opendal_reader_options_set_if_version_not_match,
    void (*)(struct opendal_reader_options*, const char*));
ASSERT_SIGNATURE(opendal_reader_options_set_if_modified_since,
    void (*)(struct opendal_reader_options*, int64_t));
ASSERT_SIGNATURE(opendal_reader_options_set_if_unmodified_since,
    void (*)(struct opendal_reader_options*, int64_t));
ASSERT_SIGNATURE(opendal_reader_options_set_content_length_hint,
    void (*)(struct opendal_reader_options*, uint64_t));
ASSERT_SIGNATURE(opendal_reader_options_set_concurrent,
    void (*)(struct opendal_reader_options*, uintptr_t));
ASSERT_SIGNATURE(opendal_reader_options_set_chunk,
    void (*)(struct opendal_reader_options*, uintptr_t));
ASSERT_SIGNATURE(opendal_reader_options_set_gap,
    void (*)(struct opendal_reader_options*, uintptr_t));
ASSERT_SIGNATURE(opendal_reader_options_set_prefetch,
    void (*)(struct opendal_reader_options*, uintptr_t));
ASSERT_SIGNATURE(opendal_operator_reader_with,
    struct opendal_error* (*)(const struct opendal_operator*, const char*,
        const struct opendal_reader_options*, struct opendal_reader**));
ASSERT_SIGNATURE(opendal_operator_reader_with_cancel,
    struct opendal_error* (*)(const struct opendal_operator*, const char*,
        const struct opendal_reader_options*, const struct opendal_cancel_token*,
        struct opendal_reader**));

TEST(OpendalReaderOptionsTest, NullPointerGuards)
{
    opendal_reader_options_set_version(nullptr, "value");
    opendal_reader_options_set_if_modified_since(nullptr, 1);
    opendal_reader_options_set_content_length_hint(nullptr, 1);
    opendal_reader_options_set_concurrent(nullptr, 1);
    opendal_reader_options_set_chunk(nullptr, 1);
    opendal_reader_options_set_prefetch(nullptr, 1);
    opendal_reader_options_free(nullptr);
}

class OpendalReaderOptionsMemoryTest : public ::testing::Test {
protected:
    const opendal_operator* p;

    void SetUp() override
    {
        opendal_operator_options* options = opendal_operator_options_new();
        opendal_operator_options_set(options, "root", "/reader-options");
        opendal_operator* op = nullptr;
        ASSERT_EQ(opendal_operator_new("memory", options, &op), nullptr);
        opendal_operator_options_free(options);
        this->p = op;

        uint8_t content[] = "0123456789abcdef";
        opendal_bytes data = {
            .data = content,
            .len = 16,
        };
        ASSERT_EQ(opendal_operator_write(this->p, "file", &data), nullptr);
    }

    void TearDown() override { opendal_operator_free(this->p); }

    static std::string error(opendal_code code) { return "error " + std::to_string(code); }

    // "create error <code>" when creating the reader fails, otherwise the
    // bytes that reading it to the end returns, or "read error <code>".
    std::string read(const char* path, const opendal_reader_options* opts)
    {
        opendal_reader* reader = nullptr;
        opendal_error* err = opendal_operator_reader_with(this->p, path, opts, &reader);
        if (err != nullptr) {
            std::string result = "create " + error(err->code);
            EXPECT_EQ(reader, nullptr);
            opendal_error_free(err);
            return result;
        }
        std::string data;
        for (;;) {
            uint8_t buf[5];
            uintptr_t n = 0;
            err = opendal_reader_read(reader, buf, sizeof(buf), &n);
            if (err != nullptr) {
                data = "read " + error(err->code);
                opendal_error_free(err);
                break;
            }
            if (n == 0) {
                break;
            }
            data.append(reinterpret_cast<const char*>(buf), n);
        }
        opendal_reader_free(reader);
        return data;
    }
};

// Without a positive chunk, creating a reader does not access storage, so a
// missing file fails the first read instead.
TEST_F(OpendalReaderOptionsMemoryTest, CreateWithoutStat)
{
    EXPECT_EQ(read("file", nullptr), "0123456789abcdef");
    EXPECT_EQ(read("missing", nullptr), "read " + error(OPENDAL_NOT_FOUND));

    opendal_reader_options* opts = opendal_reader_options_new();
    EXPECT_EQ(read("missing", opts), "read " + error(OPENDAL_NOT_FOUND));
    opendal_reader_options_set_chunk(opts, 0);
    opendal_reader_options_set_concurrent(opts, 4);
    opendal_reader_options_set_gap(opts, 0);
    opendal_reader_options_set_prefetch(opts, 2);
    EXPECT_EQ(read("file", opts), "0123456789abcdef");
    EXPECT_EQ(read("missing", opts), "read " + error(OPENDAL_NOT_FOUND));
    opendal_reader_options_free(opts);
}

// A positive chunk without a content length hint stats the file while the
// reader is created; with the hint, the reader trusts it instead.
TEST_F(OpendalReaderOptionsMemoryTest, ChunkStatsOnCreate)
{
    opendal_reader_options* opts = opendal_reader_options_new();
    opendal_reader_options_set_chunk(opts, 4);
    EXPECT_EQ(read("file", opts), "0123456789abcdef");
    EXPECT_EQ(read("missing", opts), "create " + error(OPENDAL_NOT_FOUND));
    opendal_reader_options_set_concurrent(opts, 3);
    opendal_reader_options_set_prefetch(opts, 2);
    opendal_reader_options_set_gap(opts, 1u << 20);
    EXPECT_EQ(read("file", opts), "0123456789abcdef");

    opendal_reader_options_set_content_length_hint(opts, 8);
    EXPECT_EQ(read("file", opts), "01234567");
    EXPECT_EQ(read("missing", opts), "read " + error(OPENDAL_NOT_FOUND));

    // With a hint of 0, no read reaches storage, so a missing file reads as
    // empty.
    opendal_reader_options_set_content_length_hint(opts, 0);
    EXPECT_EQ(read("missing", opts), "");
    opendal_reader_options_free(opts);
}

// Memory advertises none of the read version and condition capabilities, so
// each fails reader creation before the file is found.
TEST_F(OpendalReaderOptionsMemoryTest, CreateWithUnsupportedOption)
{
    void (*string_setters[])(opendal_reader_options*, const char*) = {
        opendal_reader_options_set_version,
        opendal_reader_options_set_if_match,
        opendal_reader_options_set_if_none_match,
        opendal_reader_options_set_if_version_match,
        opendal_reader_options_set_if_version_not_match,
    };
    for (auto set : string_setters) {
        opendal_reader_options* opts = opendal_reader_options_new();
        set(opts, "\"x\"");
        EXPECT_EQ(read("file", opts), "create " + error(OPENDAL_UNSUPPORTED));
        EXPECT_EQ(read("missing", opts), "create " + error(OPENDAL_UNSUPPORTED));
        opendal_reader_options_free(opts);
    }

    void (*timestamp_setters[])(opendal_reader_options*, int64_t) = {
        opendal_reader_options_set_if_modified_since,
        opendal_reader_options_set_if_unmodified_since,
    };
    for (auto set : timestamp_setters) {
        opendal_reader_options* opts = opendal_reader_options_new();
        set(opts, 1700000000000);
        EXPECT_EQ(read("file", opts), "create " + error(OPENDAL_UNSUPPORTED));
        EXPECT_EQ(read("missing", opts), "create " + error(OPENDAL_UNSUPPORTED));
        set(opts, INT64_MIN);
        EXPECT_EQ(read("file", opts), "create " + error(OPENDAL_CONFIG_INVALID));
        opendal_reader_options_free(opts);
    }
}

// Seeking from the end stats the file unless the reader knows its length,
// here from the content length hint or from the stat for a positive chunk.
TEST_F(OpendalReaderOptionsMemoryTest, SeekEndStatsUnlessLengthKnown)
{
    auto seek_end = [this](const char* path, const opendal_reader_options* opts) {
        opendal_reader* reader = nullptr;
        opendal_error* err = opendal_operator_reader_with(this->p, path, opts, &reader);
        if (err != nullptr) {
            std::string result = "create " + error(err->code);
            opendal_error_free(err);
            return result;
        }
        uint64_t pos = 99;
        err = opendal_reader_seek(reader, -4, OPENDAL_SEEK_END, &pos);
        std::string result = std::to_string(pos);
        if (err != nullptr) {
            result = "seek " + error(err->code);
            opendal_error_free(err);
        }
        opendal_reader_free(reader);
        return result;
    };

    opendal_reader_options* opts = opendal_reader_options_new();
    EXPECT_EQ(seek_end("file", opts), "12");
    EXPECT_EQ(seek_end("missing", opts), "seek " + error(OPENDAL_NOT_FOUND));
    opendal_reader_options_set_content_length_hint(opts, 16);
    EXPECT_EQ(seek_end("missing", opts), "12");
    opendal_reader_options_free(opts);

    opts = opendal_reader_options_new();
    opendal_reader_options_set_chunk(opts, 4);
    EXPECT_EQ(seek_end("file", opts), "12");
    opendal_reader_options_free(opts);

    // A successful end-relative seek also gives the reader the length, so a
    // later one does not stat the file again.
    opendal_reader* reader = nullptr;
    ASSERT_EQ(opendal_operator_reader_with(this->p, "file", nullptr, &reader), nullptr);
    uint64_t pos = 0;
    ASSERT_EQ(opendal_reader_seek(reader, 0, OPENDAL_SEEK_END, &pos), nullptr);
    EXPECT_EQ(pos, 16u);
    ASSERT_EQ(opendal_operator_delete(this->p, "file"), nullptr);
    ASSERT_EQ(opendal_reader_seek(reader, -2, OPENDAL_SEEK_END, &pos), nullptr);
    EXPECT_EQ(pos, 14u);
    opendal_reader_free(reader);
    EXPECT_EQ(seek_end("file", nullptr), "seek " + error(OPENDAL_NOT_FOUND));
}
