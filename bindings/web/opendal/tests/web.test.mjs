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

import { runInNewContext } from "node:vm";
import { test } from "node:test";
import assert from "node:assert/strict";
import { memory, OpenDALError, Operator, OperatorRegistry } from "@opendal/web";
import { conformance, memoryRegistry, suffixConformance } from "./conformance.mjs";

const invalid = { kind: "ConfigInvalid" };

test("Memory conformance", () => conformance(memoryRegistry()));

test("Web writes reject non-Uint8Array buffers without replacing existing data", async (t) => {
  const op = await memoryRegistry().load("memory");
  try {
    const original = Uint8Array.of(7, 8);
    const options = { maxSingleWriteBytes: 2n };
    for (const [name, input] of [
      ["DataView", new DataView(Uint8Array.of(1, 2).buffer)],
      ["Uint16Array", Uint16Array.of(0x0102)],
    ]) {
      await t.test(name, async () => {
        await op.write("file", original, options);
        await assert.rejects(op.write("file", input, options), { kind: "ConfigInvalid" });
        const { stream } = await op.readStream("file");
        assert.deepEqual(new Uint8Array(await new Response(stream).arrayBuffer()), original);
      });
    }
  } finally {
    await op[Symbol.asyncDispose]();
  }
});

test("Web writes accept Uint8Arrays from another realm and Node Buffers", async () => {
  const op = await memoryRegistry().load("memory");
  try {
    for (const input of [runInNewContext("Uint8Array.of(1, 2)"), Buffer.from([1, 2])]) {
      await op.write("file", input, { maxSingleWriteBytes: 2n });
      const { stream } = await op.readStream("file");
      const actual = new Uint8Array(await new Response(stream).arrayBuffer());
      assert.deepEqual(actual, Uint8Array.of(1, 2));
    }
  } finally {
    await op[Symbol.asyncDispose]();
  }
});

test("Memory reports that files can coexist with their descendants", async () => {
  const registry = memoryRegistry();
  for (const paths of [["file", "file/child"], ["file/child", "file"]]) {
    const op = await registry.load("memory");
    try {
      for (const path of paths) {
        await op.write(path, new Uint8Array(path.length), { maxSingleWriteBytes: 10n });
      }
      assert.equal((await op.stat("file")).contentLength, 4n);
      assert.equal((await op.stat("file/child")).contentLength, 10n);
      assert.equal(op.hints().fileAndDirCoexist, true);
    } finally {
      await op[Symbol.asyncDispose]();
    }
  }
});

test("suffix validation and response lengths", suffixConformance);

test("Web reads reject malformed range options", async (t) => {
  const op = await memoryRegistry().load("memory");
  try {
    await op.write("file", Uint8Array.of(1, 2, 3), { maxSingleWriteBytes: 3n });
    for (const [name, range] of [
      ["unknown range kind", { kind: "forwards", offset: 0n, size: 7n }],
      ["null forward size", { kind: "forward", offset: 0n, size: null }],
    ]) {
      await t.test(name, () =>
        assert.rejects(op.readStream("file", { range }), { kind: "RangeNotSatisfied" }),
      );
    }
  } finally {
    await op[Symbol.asyncDispose]();
  }
});

test("a bounded forward read checks the adapter range before opening the body", async () => {
  const instance = await memory.instantiate({});
  const adapter = await instance.createAdapter("memory", [], fetch);
  const unsupported = new OpenDALError("Unsupported", "read", "bounded ranges are unsupported");
  let opens = 0;
  adapter.read = async () => ({
    checkRange() {
      throw unsupported;
    },
    async open() {
      opens++;
      return { stream: new Blob(["file contents"]).stream() };
    },
  });
  await using op = new Operator(adapter, instance);
  await assert.rejects(
    op.readStream("file", { range: { kind: "forward", offset: 0n, size: 1n } }),
    (error) => error === unsupported,
  );
  const empty = await op.readStream("file", { range: { kind: "forward", offset: 0n, size: 0n } });
  assert.equal(await new Response(empty.stream).text(), "");
  assert.equal(opens, 0);
  const full = await op.readStream("file");
  assert.equal(await new Response(full.stream).text(), "file contents");
  assert.equal(opens, 1);
});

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

test("Memory rejects readStream when the signal aborts during open", async () => {
  const op = await memoryRegistry().load("memory");
  try {
    await op.write("file", Uint8Array.of(1), { maxSingleWriteBytes: 1n });
    for (const range of [undefined, { kind: "forward", offset: 0n, size: 1n }]) {
      const controller = new AbortController();
      const reason = new Error("caller cancelled");
      const pending = op.readStream("file", { range, signal: controller.signal });
      queueMicrotask(() => controller.abort(reason));
      await assert.rejects(pending, (error) => error === reason);
    }
  } finally {
    await op[Symbol.asyncDispose]();
  }
});

test("an interrupted read open cancels the returned body with the abort reason", async () => {
  const instance = await memory.instantiate({});
  const adapter = await instance.createAdapter("memory", [], fetch);
  const controller = new AbortController();
  const reason = new Error("caller cancelled");
  let cancelled;
  const body = new ReadableStream({
    cancel(error) {
      cancelled = error;
      throw new Error("cleanup failed");
    },
  });
  adapter.read = async () => ({
    checkRange() {},
    async open() {
      controller.abort(reason);
      return { stream: body };
    },
  });

  const op = new Operator(adapter, instance);
  try {
    await assert.rejects(
      op.readStream("file", { signal: controller.signal }),
      (error) => error === reason,
    );
    assert.equal(cancelled, reason);
  } finally {
    await op[Symbol.asyncDispose]();
  }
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

test("checked reads release the adapter's stream reader when they finish", async (t) => {
  const instance = await memory.instantiate({});
  const adapter = await instance.createAdapter("memory", [], fetch);
  let source;
  adapter.read = async () => ({
    checkRange() {},
    async open() {
      return { stream: source };
    },
  });
  const op = new Operator(adapter, instance);
  const bytes = Uint8Array.of(1, 2, 3);
  const read = (size) => op.readStream("file", { range: { kind: "forward", offset: 0n, size } });
  try {
    for (const [name, size, expected] of [
      ["exact EOF", 3n, [bytes]],
      ["truncated body", 4n, { kind: "Unexpected", message: "reader got too little data" }],
      ["oversized body", 2n, { kind: "Unexpected", message: "reader got too much data" }],
      ["consumer cancellation", 3n, undefined],
    ]) {
      await t.test(name, async () => {
        source = new Blob([bytes]).stream();
        const { stream } = await read(size);
        if (expected === undefined) {
          await stream.cancel();
        } else if (Array.isArray(expected)) {
          assert.deepEqual(await Array.fromAsync(stream), expected);
        } else {
          await assert.rejects(Array.fromAsync(stream), expected);
        }
        assert.equal(source.locked, false);
      });
    }
    await t.test("source error", async () => {
      let controller;
      source = new ReadableStream({
        start(value) {
          controller = value;
        },
      });
      const { stream } = await read(3n);
      const cause = new Error("source failed");
      controller.error(cause);
      await assert.rejects(Array.fromAsync(stream), (error) => error === cause);
      assert.equal(source.locked, false);
    });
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

test("lazy aliases share the import when a loader starts another load", async () => {
  const registry = new OperatorRegistry();
  const schemes = ["cache", "cache-alias"];
  let imports = 0;
  let aliasLoad;
  registry.registerLoader(schemes, async () => {
    imports++;
    if (imports === 1) aliasLoad = registry.load("cache-alias");
    return {
      ...memory,
      schemes,
      async instantiate(host) {
        const instance = await memory.instantiate(host);
        return {
          ...instance,
          createAdapter(_uri, options, transport) {
            return instance.createAdapter("memory", options, transport);
          },
        };
      },
    };
  });

  const first = await registry.load("cache");
  const alias = await aliasLoad;
  try {
    assert.equal(imports, 1);
  } finally {
    await first[Symbol.asyncDispose]();
    await alias[Symbol.asyncDispose]();
  }
});

test("bounded reads settle reader.closed after delivering the final chunk", async () => {
  const op = await memoryRegistry().load("memory");
  try {
    const bytes = Uint8Array.of(1, 2, 3);
    await op.write("file", bytes, { maxSingleWriteBytes: 3n });
    for (const [range, expected] of [
      [{ kind: "forward", offset: 0n, size: 3n }, "closed"],
      [{ kind: "forward", offset: 0n, size: 4n }, "Unexpected"],
      [{ kind: "suffix", length: 3n }, "closed"],
    ]) {
      const { stream } = await op.readStream("file", { range });
      const reader = stream.getReader();
      assert.deepEqual(await reader.read(), { done: false, value: bytes });
      const outcome = reader.closed.then(
        () => "closed",
        (error) => error.kind,
      );
      const checkpoint = new Promise((resolve) => setImmediate(resolve, "pending"));
      assert.equal(await Promise.race([outcome, checkpoint]), expected);
    }
  } finally {
    await op[Symbol.asyncDispose]();
  }
});

test("an abort after staging a single chunk stops the write before close", async () => {
  const instance = await memory.instantiate({});
  const adapter = await instance.createAdapter("memory", [], fetch);
  const controller = new AbortController();
  const reason = new Error("cancelled after staging");
  const openWriter = adapter.write.bind(adapter);
  adapter.write = async (...args) => {
    const writer = await openWriter(...args);
    return {
      async write(bytes) {
        await writer.write(bytes);
        controller.abort(reason);
      },
      close: () => writer.close(),
      abort: () => writer.abort(),
    };
  };
  await using op = new Operator(adapter, instance);
  await assert.rejects(
    op.write("file", Uint8Array.of(1), { maxSingleWriteBytes: 1n, signal: controller.signal }),
    (error) => error === reason,
  );
  await assert.rejects(op.stat("file"), { kind: "NotFound" });
});

test("an abort during writer creation stops the write and cleans up the writer", async () => {
  const instance = await memory.instantiate({});
  const adapter = await instance.createAdapter("memory", [], fetch);
  const controller = new AbortController();
  const reason = new Error("cancelled while opening the writer");
  let writes = 0;
  let aborts = 0;
  adapter.write = async () => {
    controller.abort(reason);
    return {
      async write() {
        writes++;
      },
      async close() {
        return { mode: "file", contentLength: 1n, isDeleted: false };
      },
      async abort() {
        aborts++;
      },
    };
  };
  const op = new Operator(adapter, instance);
  try {
    await assert.rejects(
      op.write("file", Uint8Array.of(1), { maxSingleWriteBytes: 1n, signal: controller.signal }),
      (error) => error === reason,
    );
    assert.equal(writes, 0);
    assert.equal(aborts, 1);
  } finally {
    await op[Symbol.asyncDispose]();
  }
});

test("an abort during deleter creation stops the delete", async () => {
  const instance = await memory.instantiate({});
  const adapter = await instance.createAdapter("memory", [], fetch);
  const controller = new AbortController();
  const reason = new Error("cancelled while opening the deleter");
  let deletes = 0;
  adapter.delete = async () => {
    controller.abort(reason);
    return {
      async delete() {
        deletes++;
      },
      async close() {},
    };
  };
  const op = new Operator(adapter, instance);
  try {
    await assert.rejects(
      op.delete("file", { signal: controller.signal }),
      (error) => error === reason,
    );
    assert.equal(deletes, 0);
  } finally {
    await op[Symbol.asyncDispose]();
  }
});

test("a later slice failure preserves the error details without mutating the adapter error", async () => {
  const instance = await memory.instantiate({});
  const adapter = await instance.createAdapter("memory", [], fetch);
  const capability = adapter.capability();
  adapter.capability = () => ({ ...capability, writeCanMulti: true });
  const original = Object.freeze(Object.assign(
    new OpenDALError("RateLimited", "write", "later slice failed"),
    { retryStatus: "Temporary", context: [["part", "2"]] },
  ));
  let writes = 0;
  let aborts = 0;
  adapter.write = async () => ({
    async write() {
      if (++writes === 2) throw original;
    },
    async close() {
      assert.fail("a failed write must not close");
    },
    async abort() {
      aborts++;
    },
  });
  await using op = new Operator(adapter, instance);
  const bytes = new Uint8Array(8 * 1024 * 1024 + 1);
  await assert.rejects(op.write("file", bytes, { maxSingleWriteBytes: BigInt(bytes.length) }), (error) => {
    assert.ok(error instanceof OpenDALError);
    assert.equal(error.kind, original.kind);
    assert.equal(error.operation, original.operation);
    assert.equal(error.message, original.message);
    assert.equal(error.context, original.context);
    assert.equal(error.retryStatus, "Persistent");
    assert.equal(error.cause, original);
    return true;
  });
  assert.equal(original.retryStatus, "Temporary");
  assert.equal(aborts, 1);
});

test("a failed write keeps its original error when abort also fails", async () => {
  const instance = await memory.instantiate({});
  const adapter = await instance.createAdapter("memory", [], fetch);
  const original = new OpenDALError("PermissionDenied", "write", "commit denied");
  let aborts = 0;
  adapter.write = async () => ({
    async write() {},
    async close() {
      throw original;
    },
    async abort() {
      aborts++;
      throw new Error("abort failed");
    },
  });
  const op = new Operator(adapter, instance);
  try {
    await assert.rejects(
      op.write("file", Uint8Array.of(1), { maxSingleWriteBytes: 1n }),
      (error) => error === original,
    );
    assert.equal(aborts, 1);
  } finally {
    await op[Symbol.asyncDispose]();
  }
});

test("a failed adapter open keeps its original error when disposal also fails", async () => {
  const registry = new OperatorRegistry();
  const original = new OpenDALError("ConfigInvalid", "load", "invalid options");
  let disposals = 0;
  registry.register({
    ...memory,
    async instantiate() {
      return {
        async createAdapter() {
          throw original;
        },
        async [Symbol.asyncDispose]() {
          disposals++;
          throw new Error("disposal failed");
        },
      };
    },
  });

  await assert.rejects(registry.load("memory"), (error) => error === original);
  assert.equal(disposals, 1);
});

test("operator disposal keeps the first failure and attempts both cleanups", async () => {
  for (const adapterFails of [true, false]) {
    const instance = await memory.instantiate({});
    const adapter = await instance.createAdapter("memory", [], fetch);
    const first = new OpenDALError("PermissionDenied", "dispose", "Adapter cleanup failed");
    const second = new Error("Instance cleanup failed");
    const calls = [];
    adapter[Symbol.asyncDispose] = async () => {
      calls.push("adapter");
      if (adapterFails) throw first;
    };
    instance[Symbol.asyncDispose] = async () => {
      calls.push("instance");
      throw second;
    };
    const op = new Operator(adapter, instance);
    await assert.rejects(
      op[Symbol.asyncDispose](),
      (error) => error === (adapterFails ? first : second),
    );
    await op[Symbol.asyncDispose]();
    assert.deepEqual(calls, ["adapter", "instance"]);
  }
});

test("concurrent operator disposals wait for the same cleanup", async () => {
  const instance = await memory.instantiate({});
  const adapter = await instance.createAdapter("memory", [], fetch);
  const release = Promise.withResolvers();
  let adapterDisposals = 0;
  let instanceDisposals = 0;
  adapter[Symbol.asyncDispose] = async () => {
    adapterDisposals++;
    await release.promise;
  };
  instance[Symbol.asyncDispose] = async () => {
    instanceDisposals++;
  };

  const op = new Operator(adapter, instance);
  const first = op[Symbol.asyncDispose]();
  const second = op[Symbol.asyncDispose]();
  try {
    assert.throws(() => op.info(), { kind: "Unexpected" });
    const checkpoint = new Promise((resolve) => setImmediate(resolve, "pending"));
    assert.equal(await Promise.race([second.then(() => "finished"), checkpoint]), "pending");
    assert.equal(instanceDisposals, 0);
  } finally {
    release.resolve();
    await Promise.all([first, second]);
  }
  assert.equal(adapterDisposals, 1);
  assert.equal(instanceDisposals, 1);
});

test("concurrent operator disposals observe the same failure", async () => {
  const instance = await memory.instantiate({});
  const adapter = await instance.createAdapter("memory", [], fetch);
  const failure = new Error("adapter cleanup failed");
  let instanceDisposals = 0;
  adapter[Symbol.asyncDispose] = async () => {
    throw failure;
  };
  instance[Symbol.asyncDispose] = async () => {
    instanceDisposals++;
  };

  const op = new Operator(adapter, instance);
  const results = await Promise.allSettled([op[Symbol.asyncDispose](), op[Symbol.asyncDispose]()]);
  for (const result of results) {
    assert.equal(result.status, "rejected");
    assert.equal(result.reason, failure);
  }
  assert.equal(instanceDisposals, 1);
  await op[Symbol.asyncDispose]();
});

test("readStream disposes ReaderHandle on every exit path and preserves original errors", async (t) => {
  const cases = [
    ["normal open", { mode: "ok" }],
    ["zero forward size", { mode: "zero", range: { kind: "forward", offset: 0n, size: 0n } }],
    ["zero suffix length", { mode: "zero", range: { kind: "suffix", length: 0n } }],
    ["abort after service.read", { mode: "abort-after-read" }],
    ["checkRange throws", { mode: "check-throw", range: { kind: "forward", offset: 0n, size: 1n } }],
    ["open throws", { mode: "open-throw" }],
    ["open returns after abort", { mode: "abort-during-open" }],
    ["dispose error surfaces on success", { mode: "dispose-throw-on-ok" }],
    ["dispose error does not mask read error", { mode: "dispose-throw-on-err" }],
  ];
  for (const [name, spec] of cases) {
    await t.test(name, async () => {
      const instance = await memory.instantiate({});
      const adapter = await instance.createAdapter("memory", [], fetch);
      const controller = new AbortController();
      const abortReason = new Error("read cancelled");
      const readError = new OpenDALError("NotFound", "read", "missing");
      const disposeError = new OpenDALError("Unexpected", "read", "free failed");
      let disposals = 0;

      adapter.read = async () => {
        if (spec.mode === "abort-after-read") controller.abort(abortReason);
        return {
          checkRange() {
            if (spec.mode === "check-throw") throw readError;
          },
          async open() {
            if (spec.mode === "open-throw" || spec.mode === "dispose-throw-on-err") throw readError;
            if (spec.mode === "abort-during-open") controller.abort(abortReason);
            return { stream: new Blob([Uint8Array.of(1, 2, 3)]).stream() };
          },
          async [Symbol.asyncDispose]() {
            disposals++;
            if (spec.mode === "dispose-throw-on-ok" || spec.mode === "dispose-throw-on-err") {
              throw disposeError;
            }
          },
        };
      };

      const op = new Operator(adapter, instance);
      try {
        const promise = op.readStream("file", {
          range: spec.range,
          signal: controller.signal,
        });
        if (spec.mode === "ok" || spec.mode === "zero") {
          const { stream } = await promise;
          await new Response(stream).arrayBuffer();
        } else if (spec.mode === "abort-after-read" || spec.mode === "abort-during-open") {
          await assert.rejects(promise, (err) => err === abortReason);
        } else if (spec.mode === "dispose-throw-on-ok") {
          await assert.rejects(promise, (err) => err === disposeError);
        } else {
          await assert.rejects(promise, (err) => err === readError);
        }
        assert.equal(disposals, 1);
      } finally {
        await op[Symbol.asyncDispose]();
      }
    });
  }
});

test("seeded range and chunk property test preserves byte fidelity and frees every reader", async () => {
  const instance = await memory.instantiate({});
  const adapter = await instance.createAdapter("memory", [], fetch);
  let opened = 0;
  let disposed = 0;
  let seed = 0x10459;
  const rand = () => {
    seed = (seed * 1664525 + 1013904223) >>> 0;
    return seed;
  };

  let activeChunks = [];
  let activeMeta;
  adapter.read = async () => {
    opened++;
    return {
      checkRange() {},
      async open() {
        const chunks = activeChunks;
        return {
          metadata: activeMeta,
          stream: new ReadableStream({
            start(controller) {
              for (const chunk of chunks) controller.enqueue(chunk);
              controller.close();
            },
          }),
        };
      },
      async [Symbol.asyncDispose]() {
        disposed++;
      },
    };
  };

  const op = new Operator(adapter, instance);
  try {
    for (let i = 0; i < 64; i++) {
      const fileLen = rand() % 33;
      const payload = Uint8Array.from({ length: fileLen }, (_, idx) => (idx + i) & 0xff);
      const isSuffix = (rand() & 1) === 1;
      const requested = BigInt(rand() % 40);
      const offset = isSuffix ? 0n : BigInt(rand() % (fileLen + 2));
      const range = isSuffix
        ? { kind: "suffix", length: requested }
        : { kind: "forward", offset, size: requested };

      const mode = rand() % 3; // 0 = exact, 1 = short, 2 = oversized
      const baseSlice = isSuffix
        ? payload.slice(Math.max(0, fileLen - Number(requested)))
        : payload.slice(Number(offset), Number(offset) + Number(requested));
      let delivered = baseSlice;
      if (mode === 1 && delivered.length > 0) {
        delivered = delivered.slice(0, delivered.length - 1);
      } else if (mode === 2) {
        delivered = Uint8Array.of(...delivered, 0xaa);
      }

      // Split delivered bytes into randomized chunks (including 0-byte chunks).
      activeChunks = [];
      let pos = 0;
      while (pos < delivered.length) {
        const take = rand() % 5;
        activeChunks.push(delivered.slice(pos, pos + take));
        pos += take;
      }
      activeMeta = { mode: "file", contentLength: BigInt(fileLen), isDeleted: false };

      const { stream } = await op.readStream("file", { range });
      const expectedExact = isSuffix
        ? BigInt(Math.min(fileLen, Number(requested)))
        : requested;
      const expectOk =
        requested === 0n || BigInt(delivered.length) === expectedExact;

      if (expectOk) {
        const actual = new Uint8Array(await new Response(stream).arrayBuffer());
        assert.deepEqual(actual, requested === 0n ? new Uint8Array() : delivered);
      } else {
        await assert.rejects(Array.fromAsync(stream), { kind: "Unexpected" });
      }
      assert.equal(disposed, opened);
    }
  } finally {
    await op[Symbol.asyncDispose]();
  }
});

test("readStream cancels and unlocks opened streams when reader disposal fails", async (t) => {
  const cases = [
    ["unbounded forward", { kind: "forward", offset: 0n }, false],
    ["bounded forward", { kind: "forward", offset: 0n, size: 3n }, false],
    ["suffix", { kind: "suffix", length: 3n }, false],
    ["bounded forward with rejecting cancel", { kind: "forward", offset: 0n, size: 3n }, true],
  ];
  for (const [name, range, cancelFails] of cases) {
    await t.test(name, async () => {
      const instance = await memory.instantiate({});
      const adapter = await instance.createAdapter("memory", [], fetch);
      const disposeError = new OpenDALError("Unexpected", "read", "reader dispose failed");
      let cancelled = false;
      let cancelReason;
      const source = new ReadableStream({
        pull(controller) {
          controller.enqueue(Uint8Array.of(1, 2, 3));
          controller.close();
        },
        cancel(reason) {
          cancelled = true;
          cancelReason = reason;
          if (cancelFails) throw new Error("cancel failed");
        },
      });
      let disposals = 0;
      adapter.read = async () => ({
        checkRange() {},
        async open() {
          return { stream: source };
        },
        async [Symbol.asyncDispose]() {
          disposals++;
          throw disposeError;
        },
      });
      const op = new Operator(adapter, instance);
      try {
        await assert.rejects(
          op.readStream("file", { range }),
          (error) => error === disposeError,
        );
        await new Promise((resolve) => setImmediate(resolve));
        assert.equal(disposals, 1);
        assert.equal(cancelled, true);
        assert.equal(cancelReason, disposeError);
        assert.equal(source.locked, false);
      } finally {
        await op[Symbol.asyncDispose]();
      }
    });
  }
});

test("seeded readStream lifecycle property test cancels and unlocks streams on every failed exit", async () => {
  const instance = await memory.instantiate({});
  const adapter = await instance.createAdapter("memory", [], fetch);
  let seed = 0x10837;
  const rand = () => {
    seed = (seed * 1664525 + 1013904223) >>> 0;
    return seed;
  };
  const op = new Operator(adapter, instance);
  try {
    for (let i = 0; i < 64; i++) {
      const controller = new AbortController();
      const abortReason = new Error(`abort-${i}`);
      const openError = new OpenDALError("NotFound", "read", `open-${i}`);
      const disposeError = new OpenDALError("Unexpected", "read", `dispose-${i}`);
      const rangeMode = rand() % 3;
      const range =
        rangeMode === 0
          ? { kind: "forward", offset: 0n }
          : rangeMode === 1
            ? { kind: "forward", offset: 0n, size: 3n }
            : { kind: "suffix", length: 3n };
      const openOutcome = rand() % 3; // 0 = ok, 1 = throw, 2 = abort during open
      const disposeFails = (rand() & 1) === 1;
      const cancelFails = (rand() & 1) === 1;

      let opened = false;
      let cancelled = false;
      let cancelReason;
      let disposals = 0;
      const source = new ReadableStream({
        pull(ctrl) {
          ctrl.enqueue(Uint8Array.of(1, 2, 3));
          ctrl.close();
        },
        cancel(reason) {
          cancelled = true;
          cancelReason = reason;
          if (cancelFails) throw new Error(`cancel-${i}`);
        },
      });
      adapter.read = async () => ({
        checkRange() {},
        async open() {
          if (openOutcome === 1) throw openError;
          opened = true;
          if (openOutcome === 2) controller.abort(abortReason);
          return {
            metadata: { mode: "file", contentLength: 3n, isDeleted: false },
            stream: source,
          };
        },
        async [Symbol.asyncDispose]() {
          disposals++;
          if (disposeFails) throw disposeError;
        },
      });

      const promise = op.readStream("file", { range, signal: controller.signal });
      if (openOutcome === 0 && !disposeFails) {
        const { stream } = await promise;
        assert.equal(cancelled, false);
        assert.deepEqual(await Array.fromAsync(stream), [Uint8Array.of(1, 2, 3)]);
      } else {
        const expected =
          openOutcome === 1 ? openError : openOutcome === 2 ? abortReason : disposeError;
        await assert.rejects(promise, (error) => error === expected);
        if (opened) {
          assert.equal(cancelled, true);
          assert.equal(cancelReason, expected);
        }
      }
      await new Promise((resolve) => setImmediate(resolve));
      assert.equal(disposals, 1);
      assert.equal(source.locked, false);
    }
  } finally {
    await op[Symbol.asyncDispose]();
  }
});
