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

import { OpenDALError, OperatorRegistry } from "@opendal/web";
import opfs from "@opendal/wasm-opfs";

function check(value, message) {
  if (!value) throw new Error(message);
}

async function rejects(promise, expected) {
  try {
    await promise;
  } catch (error) {
    if (error === expected || (error instanceof OpenDALError && error.kind === expected)) return;
    throw error;
  }
  throw new Error("Expected rejection: " + expected);
}

export async function test() {
  // The registry would reject Memory before reaching the packaged Wasm module.
  const instance = await opfs.instantiate({});
  try {
    await rejects(instance.createAdapter("memory://", []), "Unsupported");
  } finally {
    await instance[Symbol.asyncDispose]();
  }

  const root = crypto.randomUUID();
  const storage = await navigator.storage.getDirectory();
  const dir = await storage.getDirectoryHandle(root, { create: true });
  const registry = new OperatorRegistry();
  registry.register(opfs);
  const data = new Uint8Array(8 * 1024 * 1024 + 3).fill(7);
  data.set([0, 255, 1], data.length - 3);
  const budget = { maxSingleWriteBytes: BigInt(data.length) };
  let op;
  try {
    await rejects(registry.load("opfs://other/path"), "Unsupported");
    op = await registry.load("opfs://?root=ignored", { ROOT: root });
    check(op.info().root === "/" + root + "/" && op.hints().shared, "Rust configuration");
    check(op.capability().writeCanMulti && op.capability().readWithSuffix, "effective capabilities");
    await rejects(op.write("missing", data, { maxSingleWriteBytes: 1n }), "ConfigInvalid");
    await rejects(op.stat("missing"), "NotFound");
    const written = await op.write("//./file", data, budget);
    check(written.contentLength === budget.maxSingleWriteBytes, "close metadata");
    const file = await (await dir.getFileHandle("file")).getFile();
    check(file.size === data.length, "browser file size");
    await op[Symbol.asyncDispose]();
    op = await registry.load("opfs", { root });
    check((await op.stat("file")).contentLength === BigInt(file.size), "persisted length");
    const range = { kind: "forward", offset: BigInt(file.size - 4), size: 3n };
    const part = await op.readStream("file", { range });
    check(String(new Uint8Array(await new Response(part.stream).arrayBuffer())) === "7,0,255", "range");
    const short = await op.readStream("file", { range: { ...range, size: 5n } });
    await rejects(short.stream.pipeTo(new WritableStream()), "Unexpected");
    const full = await op.readStream("file", { range: { kind: "suffix", length: 1n << 60n } });
    const abort = new AbortController();
    const other = await op.readStream("file", { signal: abort.signal });
    const reader = other.stream.getReader();
    check((await reader.read()).value.length < file.size, "bounded open-ended read");
    abort.abort();
    await rejects(reader.closed, abort.signal.reason);
    let offset = 0;
    for await (const chunk of full.stream) {
      check(chunk.length <= 1024 * 1024, "bounded suffix");
      check(chunk.every((byte, i) => byte === data[offset + i]), "independent sibling data");
      offset += chunk.length;
    }
    check(offset === file.size, "short suffix");
    const pending = (await op.readStream("file")).stream.getReader();
    const next = pending.read();
    await pending.cancel();
    check((await next).done, "cancel outstanding pull");

    // Intercept only this isolated test realm. Dispatch the first slice to real OPFS.
    const proto = FileSystemWritableFileStream.prototype;
    const write = proto.write;
    let accepted = 0;
    try {
      proto.write = function (chunk) {
        if (accepted++) throw new DOMException("denied", "NotAllowedError");
        return write.call(this, chunk);
      };
      await op.write("file", data, budget).then(
        () => { throw new Error("partial write succeeded"); },
        (err) => check(err instanceof OpenDALError && err.kind === "PermissionDenied" &&
          err.retryStatus === "Persistent", "partially accepted write"),
      );
    } finally {
      proto.write = write;
    }

    // Abort after the browser accepts the write. Its promise cannot be revoked.
    const controller = new AbortController();
    const reason = new DOMException("stop second slice", "AbortError");
    accepted = 0;
    try {
      proto.write = function (chunk) {
        const result = write.call(this, chunk);
        if (++accepted === 2) controller.abort(reason);
        return result;
      };
      await rejects(op.write("file", data, { ...budget, signal: controller.signal }), reason);
    } finally {
      proto.write = write;
    }
    await op.write("file", new Uint8Array(), budget);
    check((await op.stat("file")).contentLength === 0n, "empty overwrite");
    await op.delete("file");
    await op.delete("file");
    await rejects(op.stat("file"), "NotFound");
  } finally {
    await op?.[Symbol.asyncDispose]();
    await storage.removeEntry(root, { recursive: true });
  }
}
