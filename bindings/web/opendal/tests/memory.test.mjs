// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

import { test } from "node:test";
import assert from "node:assert/strict";
import { memoryRegistry } from "./conformance.mjs";

test("Memory rejects trailing dot paths as directories without modifying sibling file", async () => {
  const op = await memoryRegistry().load("memory");
  try {
    const bytes = Uint8Array.of(1, 2, 3);
    await op.write("file", bytes, { maxSingleWriteBytes: 3n });
    for (const path of ["file/.", "file/./.", "."]) {
      await assert.rejects(op.stat(path), { kind: "IsADirectory" });
      await assert.rejects(op.readStream(path), { kind: "IsADirectory" });
      await assert.rejects(op.write(path, Uint8Array.of(9), { maxSingleWriteBytes: 1n }), {
        kind: "IsADirectory",
      });
      await assert.rejects(op.delete(path), { kind: "IsADirectory" });
    }
    const { stream } = await op.readStream("file");
    assert.deepEqual(new Uint8Array(await new Response(stream).arrayBuffer()), bytes);
  } finally {
    await op[Symbol.asyncDispose]();
  }
});
