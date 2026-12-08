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

#include <stdio.h>
#include <string.h>

#include "opendal.h"

int main(int argc, char **argv) {
    if (argc != 2) {
        return 2;
    }
    const char *version = opendal_c_version();
    unsigned int abi = opendal_c_abi_version();
    size_t size = opendal_c_capability_size();
    printf("C ABI %u, capability size %zu, core %s\n", abi, size,
           version ? version : "(null)");
    return !(abi == 2 && size == sizeof(opendal_capability) &&
             version && strcmp(version, argv[1]) == 0);
}
