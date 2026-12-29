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
import { memory, OperatorRegistry } from "@opendal/web";
import { conformance, memoryRegistry, suffixConformance } from "./conformance.mjs";

const invalid = { kind: "ConfigInvalid" };

test("Memory conformance", () => conformance(memoryRegistry()));
test("suffix validation and response lengths", suffixConformance);

test("registration validates ABI and all aliases before installing any", async () => {
  const registry = memoryRegistry();
  assert.throws(() => registry.register({ ...memory, schemes: ["free", "MEMORY"] }), invalid);
  assert.throws(
    () => registry.register({ ...memory, abiVersion: "1" }, { override: true }),
    invalid,
  );
  await assert.rejects(registry.load("free"), { kind: "Unsupported" });
  registry.registerLoader(["free"], async () => memory);
  await assert.rejects(registry.load("free"), invalid);
  await assert.rejects(registry.load("memory://?layers=retry"), invalid);
  await conformance(registry);
});

test("Memory reads honor cancellation when another listener stops the abort event", async () => {
  const op = await memoryRegistry().load("memory");
  try {
    const bytes = new Uint8Array(65_537);
    await op.write("file", bytes, { maxSingleWriteBytes: 65_537n });

    for (const range of [undefined, { kind: "forward", offset: 0n, size: 65_537n }]) {
      const controller = new AbortController();
      const reason = new Error("caller cancelled");
      controller.signal.addEventListener("abort", (event) => event.stopImmediatePropagation());
      const { stream } = await op.readStream("file", { range, signal: controller.signal });
      const reader = stream.getReader();
      if (range) {
        assert.equal((await reader.read()).value.byteLength, 65_536);
      }
      controller.abort(reason);
      await assert.rejects(reader.read(), (error) => error === reason);
      await assert.rejects(reader.closed, (error) => error === reason);
    }
  } finally {
    await op[Symbol.asyncDispose]();
  }
});

test("Memory reads reject during dispatch of the caller's abort event", async () => {
  const op = await memoryRegistry().load("memory");
  try {
    await op.write("file", Uint8Array.of(1), { maxSingleWriteBytes: 1n });
    const controller = new AbortController();
    const reason = new Error("caller cancelled");
    const { stream } = await op.readStream("file", { signal: controller.signal });
    const reader = stream.getReader();
    let pending;
    controller.signal.addEventListener("abort", (event) => {
      event.stopImmediatePropagation();
      pending = reader.read();
    });

    controller.abort(reason);
    await assert.rejects(pending, (error) => error === reason);
  } finally {
    await op[Symbol.asyncDispose]();
  }
});

test("aliases share lazy imports, retry failures and forward raw inputs to independent instances", async () => {
  const registry = new OperatorRegistry();
  const inputs = [];
  let imports = 0;
  registry.registerLoader(["one", "two"], async () => {
    imports++;
    if (imports === 1) return { ...memory, schemes: ["one", "two"], abiVersion: "0" };
    return {
      ...memory,
      schemes: ["two", "one"],
      async instantiate(host) {
        const instance = await memory.instantiate(host);
        return {
          ...instance,
          async createAdapter(uri, options, transport) {
            inputs.push([uri, options]);
            return instance.createAdapter("memory", [], transport);
          },
        };
      },
    };
  });
  await assert.rejects(registry.load("one"), invalid);
  const [a, b] = await Promise.all([
    registry.load("ONE://x/%2F?k=a&k=b", { KEY: "" }),
    registry.load("two"),
  ]);
  assert.equal(imports, 2);
  assert.deepEqual(
    new Map(inputs),
    new Map([
      ["ONE://x/%2F?k=a&k=b", [["KEY", ""]]],
      ["two", []],
    ]),
  );
  registry.registerLoader(["one"], async () => memory, { override: true });
  await assert.rejects(registry.load("one"), invalid);
  await a.write("file", new Uint8Array(), { maxSingleWriteBytes: 0n });
  assert.equal((await a.stat("file")).contentLength, 0n);
  await assert.rejects(b.stat("file"), { kind: "NotFound" });
  await a[Symbol.asyncDispose]();
  await b[Symbol.asyncDispose]();
});
