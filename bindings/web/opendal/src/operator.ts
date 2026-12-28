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

import {
  OpenDALError,
  type BytesRange,
  type Metadata,
  type ReadOpenResult,
  type ServiceAdapter,
  type ServiceInstance,
} from "./adapter.js";

type Options = { signal?: AbortSignal };

export class Operator implements AsyncDisposable {
  #disposed = false;
  readonly #adapter: ServiceAdapter;
  readonly #instance: ServiceInstance;

  constructor(adapter: ServiceAdapter, instance: ServiceInstance) {
    this.#adapter = adapter;
    this.#instance = instance;
  }

  get #service() {
    if (this.#disposed) throw new OpenDALError("Unexpected", "operator", "Operator disposed");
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
    const reader = await this.#service.read(path, undefined, signal);
    return reader.open(range, signal);
  }

  async write(
    path: string,
    bytes: Uint8Array,
    options: Options & { maxSingleWriteBytes: bigint },
  ): Promise<Metadata> {
    const signal = options?.signal;
    signal?.throwIfAborted();
    const budget = options?.maxSingleWriteBytes;
    if (typeof budget !== "bigint" || BigInt(bytes.byteLength) > budget) {
      throw new OpenDALError("ConfigInvalid", "write", "Invalid or exceeded single-write budget");
    }
    const writer = await this.#service.write(path, undefined, signal);
    try {
      await writer.write(bytes, signal);
      return await writer.close(signal);
    } catch (error) {
      await writer.abort();
      throw error;
    }
  }

  async delete(path: string, { signal }: Options = {}): Promise<void> {
    signal?.throwIfAborted();
    const deleter = await this.#service.delete();
    await deleter.delete(path, undefined, signal);
    await deleter.close(signal);
  }

  async [Symbol.asyncDispose]() {
    if (this.#disposed) return;
    this.#disposed = true;
    try {
      await this.#adapter[Symbol.asyncDispose]();
    } finally {
      await this.#instance[Symbol.asyncDispose]();
    }
  }
}
