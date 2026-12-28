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

#include "../test_framework.h"
#include <memory>

// The native B2 upload protocol requires POST. A portable write may use PUT.
int main()
{
    std::unique_ptr<opendal_test_config, decltype(&opendal_test_config_free)> config(
        opendal_test_config_new(), opendal_test_config_free);
    if (!config || strcmp(config->scheme, "b2") != 0) {
        fprintf(stderr, "The B2 protocol test requires a B2 setup\n");
        return 1;
    }
    opendal_presigned_request* request = nullptr;
    auto* error = opendal_operator_presign_write(config->operator_instance, "test_presign_write.txt", 3600, &request);
    if (error) {
        fprintf(stderr, "B2 presign failed with code %d\n", error->code);
        opendal_error_free(error);
        return 1;
    }
    const char* method = opendal_presigned_request_method(request);
    const bool post = method && strcmp(method, "POST") == 0;
    opendal_presigned_request_free(request);
    if (!post) {
        fprintf(stderr, "B2 presign should return POST\n");
        return 1;
    }
    return 0;
}
