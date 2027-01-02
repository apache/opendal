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

import { testReads } from "./reads.mjs";
import { OpenDALError, OperatorRegistry } from "@opendal/web";

export async function test() {
  for (const services of ["memory", "opfs", "memory,opfs"]) {
    const schemes = services.split(",");
    const registry = new OperatorRegistry();
    const load = async () => (await import(`../../dist/${services}/index.js`)).default;
    registry.registerLoader(schemes, load);
    const root = crypto.randomUUID();
    const storage = schemes.includes("opfs") ? await navigator.storage.getDirectory() : undefined;
    const dir = await storage?.getDirectoryHandle(root, { create: true });
    try {
      for (const scheme of schemes) {
        const op = await registry.load(scheme + "://", { root });
        try {
          if (op.info().scheme !== scheme || op.info().root !== "/" + root + "/") {
            throw new Error("Unexpected Rust service or root");
          }
          if (services === "memory") await testReads(op);
          const bytes = new Uint8Array([0, 255, 7]);
          await op.write("file", bytes, { maxSingleWriteBytes: 3n });
          const { stream } = await op.readStream("file");
          const actual = new Uint8Array(await new Response(stream).arrayBuffer());
          if (String(actual) !== "0,255,7") throw new Error("Unexpected " + scheme + " data");
          if (scheme === "opfs") {
            const file = await (await dir.getFileHandle("file")).getFile();
            if (file.size !== 3) throw new Error("Missing OPFS data");
          }
        } finally {
          await op[Symbol.asyncDispose]();
        }
      }
    } finally {
      await storage?.removeEntry(root, { recursive: true });
    }

    // Bypass the host registry to exercise selection inside the Wasm module.
    if (schemes.length === 1) {
      const excluded = services === "memory" ? "opfs" : "memory";
      const instance = await (await load()).instantiate({});
      try {
        await instance.createAdapter(excluded + "://", []);
        throw new Error("Loaded excluded service " + excluded);
      } catch (err) {
        if (!(err instanceof OpenDALError && err.kind === "Unsupported")) throw err;
      } finally {
        await instance[Symbol.asyncDispose]();
      }
    }
  }
  await testLayers();
  await testTrap();
}

async function expectLoadError(registry, uri, options, kind) {
  try {
    const op = await registry.load(uri, options);
    await op[Symbol.asyncDispose]();
  } catch (error) {
    if (error instanceof OpenDALError && error.operation === "load" && error.kind === kind) return;
    throw error;
  }
  throw new Error(`Expected ${kind} loading ${uri}`);
}

async function testLayers() {
  const plain = new OperatorRegistry();
  plain.register((await import("../../dist/memory,opfs/index.js")).default);
  const registry = new OperatorRegistry();
  registry.register((await import("../../dist/layered/index.js")).default);
  for (const scheme of ["memory", "opfs"]) {
    const uri = scheme + "://";
    for (const layer of ["retry", "timeout"]) {
      await expectLoadError(plain, uri, { layers: layer }, "Unsupported");
    }
    await expectLoadError(registry, uri + "?layers=retry", { "layer.retry.factor": "0" }, "ConfigInvalid");
    await expectLoadError(registry, uri, { layers: "timeout", "layer.timeout.timeout": "0s" }, "ConfigInvalid");
  }

  const memory = await registry.load("memory://", { layers: "retry,timeout" });
  try {
    await testReads(memory);
    await memory.write("file", new Uint8Array([1]), { maxSingleWriteBytes: 1n });
    if ((await memory.stat("file")).contentLength !== 1n) throw new Error("Unexpected Memory length");
  } finally {
    await memory[Symbol.asyncDispose]();
  }

  const root = crypto.randomUUID();
  const storage = await navigator.storage.getDirectory();
  const dir = await storage.getDirectoryHandle(root, { create: true });
  try {
    const file = await dir.getFileHandle("held", { create: true });
    await dir.getFileHandle("sibling", { create: true });
    const op = await registry.load("opfs://?layers=timeout,retry", {
      root, "layer.timeout.timeout": "500ms", "layer.retry.max_times": "1", "layer.retry.min_delay": "10ms",
    });
    // Hold only the first lookup. Its deadline must survive the sibling's completion.
    const prototype = FileSystemDirectoryHandle.prototype;
    const original = prototype.getFileHandle;
    const held = Promise.withResolvers();
    // Let the assertion fail even if a missing timeout leaves the first attempt waiting.
    const fallback = setTimeout(() => held.resolve(file), 5000);
    let attempts = 0;
    try {
      prototype.getFileHandle = function (name, options) {
        if (name === "held" && ++attempts === 1) return held.promise;
        return original.call(this, name, options);
      };
      await Promise.all([op.stat("held"), op.stat("sibling")]);
      if (attempts !== 2) throw new Error("Expected one retry after the OPFS timeout");
    } finally {
      prototype.getFileHandle = original;
      clearTimeout(fallback);
      held.resolve(file);
      await op[Symbol.asyncDispose]();
    }
  } finally {
    await storage.removeEntry(root, { recursive: true });
  }
}

async function expectTrap(operation, invoke) {
  try {
    await invoke();
  } catch (error) {
    if (error instanceof OpenDALError && error.kind === "Unexpected" &&
        error.retryStatus === "Permanent" && error.operation === operation) return;
    throw error;
  }
  throw new Error(`Expected ${operation} to fail after a Wasm trap`);
}

// Run last because every adapter in the Memory bundle shares its Wasm instance.
async function testTrap() {
  const { default: memory } = await import("../../dist/memory/index.js");
  const { WebReader, WebWriter } = await import("../../dist/memory/pkg/opendal.js");
  const registry = new OperatorRegistry();
  registry.register(memory);
  const op = await registry.load("memory://");
  // Query strings change the entry URL but resolve to the same wasm-bindgen module.
  const alias = await import("../../dist/memory/index.js?v=1");
  const held = await alias.default.instantiate({});
  const sibling = await held.createAdapter("memory://", []);
  const instance = await memory.instantiate({});
  const adapter = await instance.createAdapter("memory://", []);
  try {
    try {
      await op.stat("missing");
      throw new Error("Expected NotFound");
    } catch (error) {
      if (!(error instanceof OpenDALError && error.kind === "NotFound")) throw error;
    }
    // Reach Rust directly so the host's preflight abort check cannot short-circuit.
    const reason = new WebAssembly.RuntimeError("cancelled");
    try {
      await adapter.stat("file", undefined, AbortSignal.abort(reason));
      throw new Error("Expected cancellation");
    } catch (error) {
      if (error !== reason) throw error;
    }

    await op.write("source", new Uint8Array([1]), { maxSingleWriteBytes: 1n });
    let readerFrees = 0;
    const freeReader = WebReader.prototype.free;
    WebReader.prototype.free = function (...args) {
      readerFrees++;
      return freeReader.apply(this, args);
    };
    let stream;
    try {
      ({ stream } = await op.readStream("source"));
      if (readerFrees !== 1) throw new Error("Expected WebReader to be freed after open");
      const empty = await op.readStream("source", {
        range: { kind: "forward", offset: 0n, size: 0n },
      });
      await new Response(empty.stream).arrayBuffer();
      if (readerFrees !== 2) throw new Error("Expected WebReader to be freed on zero-size read");
      // Direct adapter callers may open multiple streams before disposing.
      const seed = await adapter.write("source");
      await seed.write(Uint8Array.of(1));
      await seed.close();
      const direct = await adapter.read("source");
      try {
        const first = await direct.open({ kind: "forward", offset: 0n });
        const second = await direct.open({ kind: "forward", offset: 0n });
        if (readerFrees !== 2) throw new Error("WebReader freed before direct dispose");
        await first.stream.cancel();
        await second.stream.cancel();
      } finally {
        await direct[Symbol.asyncDispose]();
      }
      if (readerFrees !== 3) throw new Error("Expected direct WebReader dispose to free once");
    } finally {
      WebReader.prototype.free = freeReader;
    }
    const pending = await sibling.write("held");
    await pending.write(new Uint8Array([37]));
    const deletion = await sibling.delete();
    const writer = await adapter.write("file");
    const deleter = await adapter.delete();
    const write = WebWriter.prototype.write;
    try {
      WebWriter.prototype.write = () => { throw new WebAssembly.RuntimeError("unreachable"); };
      await expectTrap("write", () => writer.write(new Uint8Array([1])));
    } finally {
      WebWriter.prototype.write = write;
    }
    await expectTrap("close", () => writer.close());
    await expectTrap("close", () => deleter.close());
    await expectTrap("read", () => stream.getReader().read());
    await expectTrap("info", () => op.info());
    await expectTrap("stat", () => op.stat("file"));
    await expectTrap("load", () => registry.load("memory://"));
    await expectTrap("close", () => pending.close());
    await expectTrap("close", () => deletion.close());
    const fresh = new OperatorRegistry();
    fresh.register((await import("../../dist/memory/index.js?v=2")).default);
    await expectTrap("load", () => fresh.load("memory://"));
    // Operator.write aborts this handle on failure. Keep the write diagnostic.
    await expectTrap("write", () => writer.abort());
  } finally {
    await sibling[Symbol.asyncDispose]();
    await held[Symbol.asyncDispose]();
    await adapter[Symbol.asyncDispose]();
    await instance[Symbol.asyncDispose]();
    await op[Symbol.asyncDispose]();
  }
}
