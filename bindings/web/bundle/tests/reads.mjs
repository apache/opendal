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

export async function testReads(op) {
  await op.write("bytes", Uint8Array.of(1, 2, 3), { maxSingleWriteBytes: 3n });
  const forward = { kind: "forward", offset: 0n, size: 3n };
  for (const range of [undefined, forward]) {
    const abort = new AbortController();
    const reason = new Error("caller cancelled");
    let pending;
    abort.signal.addEventListener("abort", event => {
      event.stopImmediatePropagation();
      if (range) pending = reader.read();
    });
    const { stream } = await op.readStream("bytes", { range, signal: abort.signal });
    const reader = stream.getReader();
    abort.abort(reason);
    for (const result of [range ? pending : reader.read(), reader.closed]) {
      if (await result.then(() => undefined, error => error) !== reason) {
        throw new Error("Expected the caller's abort reason");
      }
    }
  }

  for (const range of [forward, { kind: "suffix", length: 3n }]) {
    const { stream } = await op.readStream("bytes", { range });
    const reader = stream.getReader();
    if (String((await reader.read()).value) !== "1,2,3") throw new Error("Unexpected range data");
    const checkpoint = new Promise(resolve => setTimeout(() => resolve(false), 0));
    if (!await Promise.race([reader.closed.then(() => true), checkpoint])) {
      throw new Error(`Expected ${range.kind} EOF without another read`);
    }
  }

  // Rust validates each requested chunk before returning it to JavaScript.
  const { stream } = await op.readStream("bytes", { range: { ...forward, size: 4n } });
  const reader = stream.getReader();
  for (const result of [reader.read(), reader.closed]) {
    if (await result.then(() => undefined, error => error.kind) !== "Unexpected") {
      throw new Error("Expected a truncated range error");
    }
  }
}
