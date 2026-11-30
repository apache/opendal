#!/usr/bin/env bash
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

# Upload fixtures/data to a remoteStorage server for read-only behavior tests.
#
#   seed.sh <storage root URL> <bearer token> <root path> [origin]
#
# Pass `origin` when the server binds the token to an application origin.
#
# remoteStorage folders exist only while they contain a document, so each
# empty fixture directory gets a `.keep` document to make it listable.
set -euo pipefail

endpoint=${1%/}
token=$2
root=$(echo "$3" | sed -e 's#^/*#/#' -e 's#/*$#/#')
origin_header=()
if [ -n "${4:-}" ]; then
  origin_header=(-H "Origin: $4")
fi
data=$(cd "$(dirname "$0")/../data" && pwd)

encode() {
  python3 -c 'import sys, urllib.parse; print(urllib.parse.quote(sys.argv[1], safe="/-._"))' "$1"
}

put() {
  local rel=$1 file=$2
  curl -sSf -o /dev/null -X PUT \
    -H "Authorization: Bearer $token" \
    "${origin_header[@]}" \
    -H "Content-Type: application/octet-stream" \
    --data-binary "@$file" \
    "$endpoint$(encode "$root$rel")"
}

cd "$data"
find . -type f -print0 | while IFS= read -r -d '' f; do
  put "${f#./}" "$f"
done
find . -mindepth 1 -type d -empty -print0 | while IFS= read -r -d '' d; do
  put "${d#./}/.keep" /dev/null
done
