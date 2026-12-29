#!/bin/bash
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

set -euo pipefail

cd "$(dirname "$0")"
make opendal_test_runner
export LD_LIBRARY_PATH="../target/debug:${LD_LIBRARY_PATH:-}"

# The runner also exits successfully when a capability check skips the test.
OPENDAL_TEST=memory ./opendal_test_runner --test "Basic Operations::write_read" |
    awk '{ print } /^Passed: 1$/ { passed = 1 } END { exit !passed }'

export OPENDAL_TEST=memory
export OPENDAL_TEST_SKIP=write_read,behavior::presign_delete
runner=./opendal_test_runner
result=$($runner --suite 'Basic Operations')
[[ $result == *'SKIPPED: Basic Operations::write_read (OPENDAL_TEST_SKIP)'* ]]
[[ $result == *'RUNNING: Basic Operations::write_with_cache_control ... PASSED'* ]]
result=$($runner --ignored)
[[ $result == *'Total tests: 2'* && $result == *'Passed: 1'* ]]
[[ $result == *'SKIPPED: Presign Operations::presign_delete (missing required capabilities)'* ]]
result=$(OPENDAL_TEST_SKIP=__OPENDAL_TEST_UNSET__ $runner --test 'Basic Operations::write_read')
[[ $result == *'Passed: 1'* ]]

for invalid in '' ',' 'write_read,' ',write_read' 'write_read,,stat' 'write*' 'write_read,behavior::write_read' 'missing'; do
    if result=$(OPENDAL_TEST_SKIP="$invalid" $runner --test 'Basic Operations::check' 2>&1); then
        echo "Unexpectedly accepted OPENDAL_TEST_SKIP='$invalid'" >&2
        exit 1
    fi
    [[ $result == *'OPENDAL_TEST_SKIP case'* ]]
done
