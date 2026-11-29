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
#include <type_traits>

extern "C" {
#include "opendal.h"
}

// The opendal_capability fields released in C binding 0.47.8 (OpenDAL
// v0.59.5), copied from that release's header. Each must stay readable through
// its own function with this exact signature.
#define ASSERT_FLAG(name)                                                              \
    static_assert(std::is_same<decltype(&opendal_operator_info_capability_##name),      \
                      bool (*)(const struct opendal_operator_info*)>::value,            \
        "opendal_operator_info_capability_" #name " changed its signature")
#define ASSERT_LIMIT(name)                                                             \
    static_assert(std::is_same<decltype(&opendal_operator_info_capability_##name),      \
                      uintptr_t (*)(const struct opendal_operator_info*)>::value,       \
        "opendal_operator_info_capability_" #name " changed its signature")

ASSERT_FLAG(stat);
ASSERT_FLAG(stat_with_if_match);
ASSERT_FLAG(stat_with_if_none_match);
ASSERT_FLAG(stat_with_if_modified_since);
ASSERT_FLAG(stat_with_if_unmodified_since);
ASSERT_FLAG(stat_with_override_cache_control);
ASSERT_FLAG(stat_with_override_content_disposition);
ASSERT_FLAG(stat_with_override_content_type);
ASSERT_FLAG(stat_with_version);
ASSERT_FLAG(read);
ASSERT_FLAG(read_with_if_match);
ASSERT_FLAG(read_with_if_none_match);
ASSERT_FLAG(read_with_override_cache_control);
ASSERT_FLAG(read_with_override_content_disposition);
ASSERT_FLAG(read_with_override_content_type);
ASSERT_FLAG(read_with_if_modified_since);
ASSERT_FLAG(read_with_if_unmodified_since);
ASSERT_FLAG(read_with_version);
ASSERT_FLAG(write);
ASSERT_FLAG(write_can_multi);
ASSERT_FLAG(write_can_empty);
ASSERT_FLAG(write_can_append);
ASSERT_FLAG(write_with_content_type);
ASSERT_FLAG(write_with_content_disposition);
ASSERT_FLAG(write_with_content_encoding);
ASSERT_FLAG(write_with_cache_control);
ASSERT_FLAG(write_with_if_match);
ASSERT_FLAG(write_with_if_none_match);
ASSERT_FLAG(write_with_if_not_exists);
ASSERT_FLAG(write_with_user_metadata);
ASSERT_LIMIT(write_multi_max_size);
ASSERT_LIMIT(write_multi_min_size);
ASSERT_LIMIT(write_total_max_size);
ASSERT_FLAG(create_dir);
ASSERT_FLAG(delete);
ASSERT_FLAG(delete_with_version);
ASSERT_FLAG(delete_with_recursive);
ASSERT_FLAG(copy);
ASSERT_FLAG(copy_with_if_not_exists);
ASSERT_FLAG(copy_with_if_match);
ASSERT_FLAG(copy_with_source_version);
ASSERT_FLAG(copy_can_multi);
ASSERT_LIMIT(copy_multi_max_size);
ASSERT_LIMIT(copy_multi_min_size);
ASSERT_FLAG(rename);
ASSERT_FLAG(list);
ASSERT_FLAG(list_with_limit);
ASSERT_FLAG(list_with_start_after);
ASSERT_FLAG(list_with_recursive);
ASSERT_FLAG(list_with_versions);
ASSERT_FLAG(list_with_deleted);
ASSERT_FLAG(presign);
ASSERT_FLAG(presign_read);
ASSERT_FLAG(presign_stat);
ASSERT_FLAG(presign_write);
ASSERT_FLAG(presign_delete);
ASSERT_FLAG(shared);
