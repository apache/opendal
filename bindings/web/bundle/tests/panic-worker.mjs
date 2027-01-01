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
import memory from "../../dist/isolated/index.js";
import { panic_after } from "../../dist/isolated/pkg/opendal.js";

async function run(crash) {
  const registry = new OperatorRegistry();
  registry.register(memory);
  const op = await registry.load("memory://");
  try {
    await op.stat("marker");
    throw new Error("Expected an empty Memory store");
  } catch (error) {
    if (!(error instanceof OpenDALError && error.kind === "NotFound")) throw error;
  }

  const bytes = new Uint8Array([0, 255, crash ? 1 : 2]);
  await op.write("marker", bytes, { maxSingleWriteBytes: 3n });
  const { stream } = await op.readStream("marker");
  const actual = new Uint8Array(await new Response(stream).arrayBuffer());
  if (String(actual) !== String(bytes)) throw new Error("Memory round trip failed");

  if (!crash) {
    await op[Symbol.asyncDispose]();
    postMessage("recovered");
    return;
  }

  // A panic while polling the Rust future can escape the returned Promise.
  self.addEventListener("error", event => {
    if (event.error instanceof WebAssembly.RuntimeError) {
      event.preventDefault();
      postMessage("trapped");
    }
  });
  const pending = panic_after(op.stat("marker"));
  postMessage("armed");
  await pending;
  throw new Error("The Rust panic unexpectedly resolved");
}

self.onmessage = ({ data }) => {
  run(data).catch(error => postMessage({ failure: String(error) }));
};
