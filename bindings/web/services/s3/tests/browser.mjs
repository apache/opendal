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

import { OpenDALError, Operator } from "@opendal/web";
import s3 from "@opendal/wasm-s3";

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
  const instance = await s3.instantiate({});
  const uri = "s3://test-bucket/";
  const entries = Object.entries({
    provider: "custom",
    endpoint: "https://storage.invalid",
    region: "us-east-1",
    access_key_id: "test-only",
    secret_access_key: "test-only",
  });
  await rejects(instance.createAdapter(uri, entries), "ConfigInvalid");
  await rejects(instance.createAdapter("memory://", [], async () => {}), "Unsupported");

  // Hold both signed requests at the host boundary until the caller cancels.
  const requests = [];
  const ready = Promise.withResolvers();
  async function open(name) {
    const adapter = await instance.createAdapter(uri, entries, async (url, init) => {
      requests.push({ name, url, init });
      if (requests.length === 2) ready.resolve();
      return new Promise((_, reject) => {
        init.signal.addEventListener("abort", () => reject(init.signal.reason), { once: true });
      });
    });
    return new Operator(adapter, instance);
  }
  const first = await open("first");
  const second = await open("second");
  const a = new AbortController();
  const b = new AbortController();
  try {
    await rejects(first.write("file", new Uint8Array(2), { maxSingleWriteBytes: 1n }), "ConfigInvalid");
    check(!requests.length, "Over-budget write reached the transport");
    const one = first.stat("a", { signal: a.signal });
    const two = second.stat("b", { signal: b.signal });
    await Promise.race([ready.promise, one, two]);
    check(requests.length === 2, "Expected two signed requests");
    const left = requests.find(r => r.name === "first");
    const right = requests.find(r => r.name === "second");
    check(left?.url.endsWith("/test-bucket/a") && right?.url.endsWith("/test-bucket/b"), "Wrong callback");
    for (const { init } of requests) {
      check(init.headers.get("authorization")?.startsWith("AWS4-HMAC-SHA256 "), "Missing signature");
    }
    a.abort();
    await rejects(one, a.signal.reason);
    check(left.init.signal.aborted && !right.init.signal.aborted, "Cancellation crossed adapters");
    b.abort();
    await rejects(two, b.signal.reason);
    check(right.init.signal.aborted, "Second request still pending");
  } finally {
    a.abort();
    b.abort();
    await first[Symbol.asyncDispose]();
    await second[Symbol.asyncDispose]();
  }
}
