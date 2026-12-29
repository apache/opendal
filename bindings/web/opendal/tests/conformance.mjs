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

import { OpenDALError, Operator, OperatorRegistry, memory } from "../dist/index.js";

function check(condition, message) {
  if (!condition) throw new Error(message);
}

async function rejects(promise, kind) {
  try {
    await promise;
  } catch (error) {
    if (kind === "AbortError" ? error.name === kind : error.kind === kind) return;
    throw error;
  }
  throw new Error("Expected " + kind);
}

const budget = { maxSingleWriteBytes: 131072n };

export async function conformance(registry) {
  const op = await registry.load("memory://");
  const sibling = await registry.load("MEMORY");
  try {
    const data = new Uint8Array([0, 255, 2, 3]);
    const written = await op.write("/a//./b", data, budget);
    data.fill(42);
    check(written.contentLength === 4n && !op.capability().writeCanMulti, "single write");
    check((await op.stat("a/b")).contentLength === 4n, "normalized path");
    await rejects(sibling.stat("a/b"), "NotFound");
    await rejects(op.write("a/b", data, { maxSingleWriteBytes: 3n }), "ConfigInvalid");
    const range = await op.readStream("a/b", { range: { kind: "forward", offset: 1n, size: 3n } });
    check(
      range.rangeOffset === 1n && range.size === 3n && range.metadata.contentLength === 4n,
      "range metadata",
    );
    const received = [];
    for await (const chunk of range.stream) {
      received.push(...chunk);
      chunk.fill(0);
    }
    check(String(received) === "255,2,3", "exact bounded read");
    const short = await op.readStream("a/b", { range: { kind: "forward", offset: 1n, size: 9n } });
    const prefix = [];
    async function consumeShortRead() {
      for await (const chunk of short.stream) prefix.push(...chunk);
    }
    await rejects(consumeShortRead(), "Unexpected");
    check(String(prefix) === "255,2,3", "available prefix before early EOF");
    const max = (1n << 64n) - 1n;
    await rejects(
      op.readStream("a/b", { range: { kind: "forward", offset: 1n, size: max } }),
      "RangeNotSatisfied",
    );
    const empty = await op.readStream("missing", {
      range: { kind: "forward", offset: max, size: 0n },
    });
    check((await empty.stream.getReader().read()).done, "empty range without storage access");
    const tail = await op.readStream("a/b", { range: { kind: "forward", offset: 1n } });
    check(
      String(new Uint8Array(await new Response(tail.stream).arrayBuffer())) === "255,2,3",
      "open-ended read",
    );
    const suffix = await op.readStream("a/b", { range: { kind: "suffix", length: 2n ** 60n } });
    check(
      String(new Uint8Array(await new Response(suffix.stream).arrayBuffer())) === "0,255,2,3",
      "short suffix and snapshot",
    );
    await rejects(
      op.readStream("a/b", { range: { kind: "forward", offset: 4n, size: 1n } }),
      "RangeNotSatisfied",
    );

    const controller = new AbortController();
    const signal = controller.signal;
    const pending = op.write("a/b", data, { ...budget, signal });
    controller.abort();
    await rejects(pending, "AbortError");
    const unchanged = await op.readStream("a/b");
    check(
      String(new Uint8Array(await new Response(unchanged.stream).arrayBuffer())) === "0,255,2,3",
      "aborted overwrite",
    );
    await op.write("a/b", new Uint8Array(131072).fill(7), budget);
    const abort = new AbortController();
    const full = { kind: "forward", offset: 0n, size: 131072n };
    const a = await op.readStream("a/b", {
      range: { kind: "suffix", length: 131072n },
      signal: abort.signal,
    });
    const b = await op.readStream("a/b", { range: full });
    const reader = a.stream.getReader();
    check((await reader.read()).value[0] === 7, "first chunk");
    abort.abort();
    await rejects(reader.closed, "AbortError");
    await rejects(reader.read(), "AbortError");
    const cancelled = await op.readStream("a/b", { range: full });
    await cancelled.stream.cancel();
    check((await cancelled.stream.getReader().read()).done, "cancelled stream closed");
    await op.delete("a/b");
    await op.delete("a/b");
    await rejects(op.stat("a/b"), "NotFound");
    const bytes = new Uint8Array(await new Response(b.stream).arrayBuffer());
    check(
      bytes.length === 131072 && bytes.every((byte) => byte === 7),
      "independent sibling snapshot",
    );
  } finally {
    await op[Symbol.asyncDispose]();
    await sibling[Symbol.asyncDispose]();
  }
  await rejects(op.stat("a/b"), "Unexpected");
}

// Memory always returns complete file metadata. Exercise the public adapter
// boundary with responses that omit it or end before the requested suffix.
export async function suffixConformance() {
  const instance = await memory.instantiate({});
  const adapter = await instance.createAdapter("memory", [], fetch);
  const op = new Operator(adapter, instance);
  const read = async (length) => {
    const { stream } = await op.readStream("file", { range: { kind: "suffix", length } });
    // Response body consumers can replace the stream error with a TypeError.
    const bytes = [];
    for await (const chunk of stream) bytes.push(...chunk);
    return new TextDecoder().decode(new Uint8Array(bytes));
  };
  try {
    const capability = adapter.capability();
    adapter.capability = () => capability;
    let body = "lo";
    let metadata = { mode: "file", contentLength: 5n, isDeleted: false };
    const reader = {
      checkRange() {},
      async open() {
        return { metadata, size: metadata && BigInt(body.length), stream: new Response(body).body };
      },
    };
    adapter.read = async () => reader;
    await rejects(read(3n), "Unexpected");
    metadata = undefined;
    check((await read(3n)) === "lo", "unknown object length permits short suffix");
    body = "hello!";
    await rejects(read(3n), "Unexpected");
    metadata = { mode: "file", contentLength: 5n, isDeleted: false };
    await rejects(read(10n), "Unexpected");

    let cancelled;
    reader.open = async () => ({
      stream: new ReadableStream({
        cancel(reason) {
          cancelled = reason;
        },
      }),
    });
    const suffix = await op.readStream("file", { range: { kind: "suffix", length: 3n } });
    await suffix.stream.cancel("stop");
    check(cancelled === "stop", "suffix cancellation reaches the source");

    reader.open = async () => {
      throw new Error("suffix must not open");
    };
    capability.readWithSuffix = false;
    let factories = 0;
    adapter.read = async () => {
      factories++;
      throw new OpenDALError("NotFound", "read", "file missing");
    };
    await rejects(read(3n), "Unsupported");
    check(factories === 0, "unsupported suffix must not dispatch a read");
    await rejects(read(0n), "NotFound");
    adapter.read = async () => reader;
    reader.checkRange = () => {
      throw new Error("zero suffix must not check the reader");
    };
    check((await read(0n)) === "", "zero suffix requires no suffix capability");
    capability.readWithSuffix = true;
    reader.checkRange = () => {
      throw new OpenDALError("Unsupported", "read", "forward only");
    };
    await rejects(read(3n), "Unsupported");
    check((await read(0n)) === "", "zero suffix skips reader validation");
  } finally {
    await op[Symbol.asyncDispose]();
  }
}

export function memoryRegistry() {
  const registry = new OperatorRegistry();
  registry.register(memory);
  return registry;
}
