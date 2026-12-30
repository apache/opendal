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

import {
  OpenDALError,
  type BytesRange,
  type Metadata,
  type ServiceAdapter,
  type ServicePackage,
} from "./adapter.js";
import { checkRange } from "./operator.js";

function file(path: string, operation: string) {
  const parts = path.split("/");
  const key = parts.filter((part) => part && part !== ".").join("/");
  if (!key || path.endsWith("/") || parts[parts.length - 1] === ".") {
    throw new OpenDALError("IsADirectory", operation, "Expected a file path");
  }
  return key;
}

function metadata(bytes: Uint8Array): Metadata {
  return { mode: "file", contentLength: BigInt(bytes.length), isDeleted: false };
}

// Keep the immutable snapshot until EOF. Copy only the chunk returned to the caller.
function stream(bytes: Uint8Array, signal?: AbortSignal) {
  // A caller's listener can stop propagation on its own signal.
  const readSignal = signal && AbortSignal.any([signal]);
  let offset = 0;
  let abort: () => void;
  return new ReadableStream<Uint8Array>(
    {
      start(controller) {
        if (readSignal) {
          abort = () => controller.error(readSignal.reason);
          readSignal.addEventListener("abort", abort, { once: true });
        }
      },
      pull(controller) {
        readSignal?.throwIfAborted();
        const end = Math.min(offset + 64 * 1024, bytes.length);
        if (end > offset) controller.enqueue(bytes.slice(offset, end));
        offset = end;
        if (offset === bytes.length) {
          readSignal?.removeEventListener("abort", abort);
          controller.close();
        }
      },
      cancel() {
        readSignal?.removeEventListener("abort", abort);
      },
    },
    { highWaterMark: 0 },
  );
}

function createMemory(): ServiceAdapter {
  const files = new Map<string, Uint8Array>();
  function get(key: string, operation: string) {
    const bytes = files.get(key);
    if (!bytes) throw new OpenDALError("NotFound", operation, "File not found");
    return bytes;
  }

  return {
    info: () => ({ scheme: "memory", root: "/", name: "" }),
    hints: () => ({ shared: false, fileAndDirCoexist: true, dirStat: false }),
    capability: () => ({
      stat: true,
      read: true,
      readWithSuffix: true,
      write: true,
      writeCanMulti: false,
      delete: true,
    }),
    async stat(path, _, signal) {
      signal?.throwIfAborted();
      return metadata(get(file(path, "stat"), "stat"));
    },
    async read(path, _, signal) {
      signal?.throwIfAborted();
      const key = file(path, "read");
      return {
        checkRange,
        async open(range, signal) {
          signal?.throwIfAborted();
          checkRange(range);
          const bytes = get(key, "read");
          const length = BigInt(bytes.length);
          let start: bigint;
          let end = length;
          if (range.kind === "suffix") {
            start = range.length < length ? length - range.length : 0n;
          } else {
            start = range.offset;
            if (start >= length && range.size !== undefined && range.size > 0n) {
              throw new OpenDALError("RangeNotSatisfied", "read", "Range starts beyond EOF");
            }
            if (start > length) start = length;
            if (range.size !== undefined && start + range.size < length) end = start + range.size;
          }
          return {
            metadata: metadata(bytes),
            rangeOffset: start,
            size: end - start,
            stream: stream(bytes.subarray(Number(start), Number(end)), signal),
          };
        },
      };
    },
    async write(path, _, signal) {
      signal?.throwIfAborted();
      const key = file(path, "write");
      let pending: Uint8Array | undefined;
      let done = false;
      return {
        async write(chunk, signal) {
          signal?.throwIfAborted();
          if (done || pending) throw new OpenDALError("Unsupported", "write", "Single write only");
          pending = new Uint8Array(chunk);
        },
        async close(signal) {
          signal?.throwIfAborted();
          if (done) throw new OpenDALError("Unexpected", "close", "Writer closed");
          done = true;
          const bytes = pending ?? new Uint8Array();
          files.set(key, bytes);
          return metadata(bytes);
        },
        async abort() {
          done = true;
          pending = undefined;
        },
      };
    },
    async delete() {
      return {
        async delete(path, _, signal) {
          signal?.throwIfAborted();
          files.delete(file(path, "delete"));
        },
        async close() {},
      };
    },
    async [Symbol.asyncDispose]() {
      files.clear();
    },
  };
}

export const memory: ServicePackage = {
  name: "@opendal/web",
  version: "0.1.0",
  abiVersion: "0.1",
  schemes: ["memory"],
  async instantiate() {
    return {
      async createAdapter(uri, options) {
        if (!/^memory(?::\/\/\/?)?$/i.test(uri) || options.length) {
          throw new OpenDALError("ConfigInvalid", "load", "Memory accepts no configuration");
        }
        return createMemory();
      },
      async [Symbol.asyncDispose]() {},
    };
  },
};
