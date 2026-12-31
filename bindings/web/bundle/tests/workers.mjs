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

import { OperatorRegistry } from "@opendal/web";
import { testReads } from "./reads.mjs";
import bundle from "./index.js";

const registry = new OperatorRegistry();
registry.register(bundle);
let writes = 0;

export default {
  async test(_, env) {
    await Promise.all([1, 2].map(async id => {
      const response = await env.APP.fetch(`https://memory/${id}`);
      if (await response.text() !== String(id)) throw new Error("Request data leaked");
    }));
  },

  async fetch(request) {
    const op = await registry.load("memory:///worker");
    try {
      if (op.info().root !== "/worker/") throw new Error("Expected Rust Memory");
      const id = Number(new URL(request.url).pathname.slice(1));
      await testReads(op);
      const bytes = new Uint8Array(1024 * 1024 + 1).fill(id);
      await op.write("file", bytes, { maxSingleWriteBytes: BigInt(bytes.length) });
      // Both requests must finish writing in this isolate before either reads.
      writes++;
      for (let i = 0; writes < 2 && i < 100; i++) await scheduler.wait(10);
      if (writes !== 2) throw new Error("Requests did not overlap");

      const abort = new AbortController();
      const { stream } = await op.readStream("file", { signal: abort.signal });
      const sibling = await op.readStream("file");
      const reader = stream.getReader();
      const { value } = await reader.read();
      if (value[0] !== id || value.length >= bytes.length) throw new Error("Expected a partial read");
      abort.abort();
      try {
        await reader.read();
        throw new Error("Read continued after abort");
      } catch (error) {
        if (error !== abort.signal.reason) throw error;
      }
      const result = new Uint8Array(await new Response(sibling.stream).arrayBuffer());
      if (result.length !== bytes.length || !result.every(b => b === id)) throw new Error("Sibling read failed");
      await op.delete("file");
      try {
        await op.stat("file");
        throw new Error("File survived delete");
      } catch (error) {
        if (error.kind !== "NotFound") throw error;
      }
      return new Response(String(result[0]));
    } finally {
      await op[Symbol.asyncDispose]();
    }
  },
};
