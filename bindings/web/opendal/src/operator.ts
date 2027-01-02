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
  type ReadOpenResult,
  type ServiceAdapter,
  type ServiceInstance,
} from "./adapter.js";

type Options = { signal?: AbortSignal };

const U64_MAX = (1n << 64n) - 1n;
const TYPED_ARRAY_PROTOTYPE = Object.getPrototypeOf(Uint8Array.prototype);

export function checkRange(range: BytesRange) {
  if (range.kind !== "forward" && range.kind !== "suffix") {
    throw new OpenDALError("RangeNotSatisfied", "read", "Expected a forward or suffix range");
  }
  const values = range.kind === "suffix"
    ? [range.length]
    : [range.offset, range.size === undefined ? 0n : range.size];
  if (values.some((n) => typeof n !== "bigint" || n < 0n || n > U64_MAX)) {
    throw new OpenDALError("RangeNotSatisfied", "read", "Expected unsigned 64-bit range");
  }
  if (range.kind === "forward" && range.size !== undefined && range.offset + range.size > U64_MAX) {
    throw new OpenDALError("RangeNotSatisfied", "read", "Range end exceeds u64::MAX");
  }
}

function checkedStream(stream: ReadableStream<Uint8Array>, size: bigint, exact: boolean) {
  const source = stream.getReader();
  let remaining = size;
  let pendingRead = Promise.resolve();
  let cancelled = false;
  const cancelSource = (reason: unknown) => {
    cancelled = true;
    const completion = source.cancel(reason);
    source.releaseLock();
    return completion;
  };
  return new ReadableStream<Uint8Array>(
    {
      start(controller) {
        source.closed
          // The source may close while the final chunk is still in flight.
          .then(() => pendingRead)
          .then(
            () => {
              if (cancelled) return;
              source.releaseLock();
              if (exact && remaining !== 0n) {
                controller.error(new OpenDALError("Unexpected", "read", "reader got too little data"));
              } else {
                controller.close();
              }
            },
            (error) => {
              if (cancelled) return;
              source.releaseLock();
              controller.error(error);
            },
          );
      },
      pull(controller) {
        pendingRead = source.read().then(async ({ done, value }) => {
          if (done || cancelled) return;
          remaining -= BigInt(value.byteLength);
          if (remaining < 0n) {
            const error = new OpenDALError("Unexpected", "read", "reader got too much data");
            controller.error(error);
            await cancelSource(error);
            return;
          }
          controller.enqueue(value);
        });
        return pendingRead;
      },
      cancel: cancelSource,
    },
    { highWaterMark: 0 },
  );
}

export class Operator implements AsyncDisposable {
  #disposal: Promise<void> | "disposed" | undefined;
  readonly #adapter: ServiceAdapter;
  readonly #instance: ServiceInstance;

  constructor(adapter: ServiceAdapter, instance: ServiceInstance) {
    this.#adapter = adapter;
    this.#instance = instance;
  }

  get #service() {
    if (this.#disposal) throw new OpenDALError("Unexpected", "operator", "Operator disposed");
    return this.#adapter;
  }

  info() {
    return this.#service.info();
  }
  capability() {
    return this.#service.capability();
  }
  hints() {
    return this.#service.hints();
  }

  async stat(path: string, { signal }: Options = {}): Promise<Metadata> {
    signal?.throwIfAborted();
    return this.#service.stat(path, undefined, signal);
  }

  async readStream(
    path: string,
    { range = { kind: "forward", offset: 0n }, signal }: Options & { range?: BytesRange } = {},
  ): Promise<ReadOpenResult> {
    signal?.throwIfAborted();
    range = { ...range };
    checkRange(range);
    const service = this.#service;
    if (range.kind === "suffix" && range.length > 0n && !service.capability().readWithSuffix) {
      throw new OpenDALError("Unsupported", "read", "Suffix reads are unsupported");
    }
    const reader = await service.read(path, undefined, signal);
    let failed = false;
    let stream: ReadableStream<Uint8Array> | undefined;
    try {
      signal?.throwIfAborted();
      const size = range.kind === "forward" ? range.size : range.length;
      if (size === 0n) {
        return {
          size: 0n,
          stream: new ReadableStream({
            start(controller) {
              controller.close();
            },
          }),
        };
      }
      if (size !== undefined) reader.checkRange(range);
      const result = await reader.open(range, signal);
      stream = result.stream;
      if (signal?.aborted) {
        // Report cancellation promptly even if cleanup fails or takes time.
        void stream.cancel(signal.reason).catch(() => {});
        stream = undefined;
        signal.throwIfAborted();
      }
      if (size === undefined) return result;

      // Only this response's file metadata describes the full object. The
      // response size can refer to a partial range, even for a truncated read.
      let limit = size;
      let exact = range.kind === "forward";
      if (range.kind === "suffix" && result.metadata?.mode === "file") {
        const length = result.metadata.contentLength;
        if (length < limit) limit = length;
        exact = true;
      }
      stream = checkedStream(result.stream, limit, exact);
      return { ...result, stream };
    } catch (error) {
      failed = true;
      void stream?.cancel(error).catch(() => {});
      throw error;
    } finally {
      try {
        await reader[Symbol.asyncDispose]?.();
      } catch (error) {
        // Keep the original read failure when reader cleanup also fails.
        if (!failed) {
          void stream?.cancel(error).catch(() => {});
          throw error;
        }
      }
    }
  }

  async write(
    path: string,
    bytes: Uint8Array,
    options: Options & { maxSingleWriteBytes: bigint },
  ): Promise<Metadata> {
    const signal = options?.signal;
    signal?.throwIfAborted();
    // Read the native tag so Uint8Arrays from other realms are accepted.
    if (Reflect.get(TYPED_ARRAY_PROTOTYPE, Symbol.toStringTag, bytes) !== "Uint8Array") {
      throw new OpenDALError("ConfigInvalid", "write", "Expected a Uint8Array");
    }
    const budget = options?.maxSingleWriteBytes;
    if (typeof budget !== "bigint" || BigInt(bytes.byteLength) > budget) {
      throw new OpenDALError("ConfigInvalid", "write", "Invalid or exceeded single-write budget");
    }
    const service = this.#service;
    const multi = service.capability().writeCanMulti;
    const writer = await service.write(path, undefined, signal);
    const chunk = 8 * 1024 * 1024;
    let offset = 0;
    try {
      signal?.throwIfAborted();
      if (multi && bytes.byteLength > chunk) {
        while (offset < bytes.byteLength) {
          await writer.write(bytes.subarray(offset, offset + chunk), signal);
          offset += chunk;
          signal?.throwIfAborted();
        }
      } else {
        await writer.write(bytes, signal);
        signal?.throwIfAborted();
      }
      return await writer.close(signal);
    } catch (error) {
      // OPFS may already be closing. Cleanup must not delay cancellation.
      if (signal?.aborted && error === signal.reason) {
        void writer.abort().catch(() => {});
        throw error;
      }
      try {
        await writer.abort();
      } catch {
        // Keep the original write failure when abort also fails.
      }
      if (offset > 0 && offset < bytes.byteLength && error instanceof OpenDALError) {
        // Rust sees separate writes, but the caller cannot replay just the failed slice.
        throw Object.assign(new OpenDALError(error.kind, error.operation, error.message), {
          retryStatus: "Persistent",
          requestSigningFailure: error.requestSigningFailure,
          context: error.context,
          cause: error,
        });
      }
      throw error;
    }
  }

  async delete(path: string, { signal }: Options = {}): Promise<void> {
    signal?.throwIfAborted();
    const deleter = await this.#service.delete();
    signal?.throwIfAborted();
    await deleter.delete(path, undefined, signal);
    await deleter.close(signal);
  }

  async [Symbol.asyncDispose]() {
    if (this.#disposal === "disposed") return;
    // Record the in-flight cleanup before calling the adapter's hooks.
    this.#disposal ??= Promise.resolve()
      .then(async () => {
        try {
          await this.#adapter[Symbol.asyncDispose]();
        } catch (error) {
          try {
            await this.#instance[Symbol.asyncDispose]();
          } catch {
            // Keep the adapter failure if instance cleanup also fails.
          }
          throw error;
        }
        await this.#instance[Symbol.asyncDispose]();
      })
      .finally(() => {
        this.#disposal = "disposed";
      });
    return this.#disposal;
  }
}
