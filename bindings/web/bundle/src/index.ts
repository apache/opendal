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

import { OpenDALError, type ServicePackage } from "@opendal/web";
import init, { initSync, load, type WebStream } from "./pkg/opendal.js";
import { name, schemes, wasm } from "./manifest.js";

// wasm-bindgen initializes one Wasm instance for all adapters in this module.
let trapped = false;

function check(operation: string) {
  if (trapped) throw new OpenDALError("Unexpected", operation, "Wasm instance trapped");
}

function fail(operation: string, error: unknown): never {
  if (!(error instanceof WebAssembly.RuntimeError)) throw error;
  trapped = true;
  throw new OpenDALError("Unexpected", operation, error.message);
}

// Catch only synchronous traps. Operation promises may reject with any abort reason.
function call<T>(operation: string, invoke: () => T): T {
  check(operation);
  try {
    return invoke();
  } catch (error) {
    fail(operation, error);
  }
}

function readable(source: WebStream, remaining: bigint | undefined, readSignal?: AbortSignal) {
  const cancel = new AbortController();
  let pulling = false;
  let abort: () => void;

  function stop() {
    if (cancel.signal.aborted) return;
    readSignal?.removeEventListener("abort", abort);
    cancel.abort();
    // wasm-bindgen holds an exclusive borrow until pull settles.
    if (!pulling && !trapped) call("read", () => source.free());
  }

  return new ReadableStream<Uint8Array>({
    start(controller) {
      abort = () => {
        controller.error(readSignal!.reason);
        stop();
      };
      if (readSignal?.aborted) abort();
      else readSignal?.addEventListener("abort", abort, { once: true });
    },
    async pull(controller) {
      // A caller's abort listener can request a read during dispatch.
      if (readSignal?.aborted) return abort();
      pulling = true;
      try {
        const chunk = await call("read", () => source.pull(cancel.signal));
        if (cancel.signal.aborted) return;
        if (chunk) {
          if (remaining !== undefined) {
            remaining -= BigInt(chunk.byteLength);
            if (remaining < 0n) {
              throw new OpenDALError("Unexpected", "read", "reader got too much data");
            }
          }
          controller.enqueue(chunk);
          if (remaining === undefined || remaining !== 0n) return;

          // Rust checks completion on the next poll. Only probe at the range
          // boundary so reads never prefetch another requested chunk.
          const extra = await call("read", () => source.pull(cancel.signal));
          if (cancel.signal.aborted) return;
          if (extra) throw new OpenDALError("Unexpected", "read", "reader got too much data");
        }
        controller.close();
        stop();
      } catch (error) {
        if (!cancel.signal.aborted) {
          controller.error(error);
          stop();
        }
      } finally {
        pulling = false;
        if (cancel.signal.aborted && !trapped) call("read", () => source.free());
      }
    },
    cancel: stop,
  }, { highWaterMark: 0 });
}

let pending: ReturnType<typeof init> | undefined;

const bundle: ServicePackage = {
  name,
  version: "0.1.0",
  abiVersion: "0.1",
  schemes,
  async instantiate() {
    if (wasm !== null) {
      // Workers supply a compiled module. Never share a request's promise across loads.
      if (!(wasm instanceof WebAssembly.Module)) throw new TypeError("Expected a compiled Wasm module");
      call("load", () => initSync({ module: wasm }));
    } else {
      check("load");
      // The async loader reports traps from the Wasm start function by rejection.
      pending ??= init().catch((error) => {
        pending = undefined;
        fail("load", error);
      });
      await pending;
    }
    return {
      async [Symbol.asyncDispose]() {},
      async createAdapter(uri, options, transport) {
        const pairs = options.flat();
        const op = call("load", () => load(uri, pairs, transport));
        const cap = call("capability", () => op.capability());
        return {
          info: () => call("info", () => op.info()),
          capability: () => call("capability", () => op.capability()),
          hints: () => call("hints", () => op.hints()),
          stat: async (path, _, signal) => call("stat", () => op.stat(path, signal)),
          async read(path, _, signal) {
            const reader = await call("read", () => op.read(path, signal));
            let pendingOpens = 0;
            let disposeRequested = false;
            let freed = false;
            function release() {
              if (!disposeRequested || freed || pendingOpens > 0 || trapped) return;
              freed = true;
              call("read", () => reader.free());
            }
            return {
              checkRange(range) {
                check("read");
                if (range.kind === "suffix" && range.length && !cap.readWithSuffix) {
                  throw new OpenDALError("Unsupported", "read", "Suffix reads are unsupported");
                }
              },
              async open(range, signal) {
                if (disposeRequested || freed) {
                  throw new OpenDALError("Unexpected", "read", "Reader disposed");
                }
                pendingOpens++;
                try {
                  // The caller can stop propagation on its own signal during open or pull.
                  const readSignal = signal && AbortSignal.any([signal]);
                  const offset = range.kind === "forward" ? range.offset : undefined;
                  const size = range.kind === "forward" ? range.size : range.length;
                  const source = await call("read", () => reader.open(offset, size, readSignal));
                  return { stream: readable(source, size, readSignal) };
                } finally {
                  pendingOpens--;
                  release();
                }
              },
              async [Symbol.asyncDispose]() {
                disposeRequested = true;
                release();
              },
            };
          },
          async write(path, _, signal) {
            const writer = await call("write", () => op.write(path, signal));
            // Operator.write aborts on failure. If this writer trapped, cleanup
            // cannot enter Wasm and must report the original operation and message.
            let failure: OpenDALError | undefined;
            function invoke<T>(operation: string, run: () => T): T {
              try {
                return call(operation, run);
              } catch (error) {
                if (trapped && error instanceof OpenDALError) failure ??= error;
                throw error;
              }
            }
            return {
              write: async (bytes, signal) => invoke("write", () => writer.write(bytes, signal)),
              async close(signal) {
                const result = await invoke("close", () => writer.close(signal));
                invoke("close", () => writer.free());
                return result;
              },
              async abort(signal) {
                if (failure) throw failure;
                return call("abort", () => writer.abort(signal));
              },
            };
          },
          async delete() {
            check("delete");
            return {
              delete: async (path, _, signal) => call("delete", () => op.delete(path, signal)),
              async close(signal) {
                check("close");
                signal?.throwIfAborted();
              },
            };
          },
          async [Symbol.asyncDispose]() {
            if (!trapped) call("dispose", () => op.free());
          },
        };
      },
    };
  },
};

export default bundle;
