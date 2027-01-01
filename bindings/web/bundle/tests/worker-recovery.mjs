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

async function exercise(crash) {
  const url = new URL("../../dist/isolated/pkg/worker.js", import.meta.url);
  const worker = new Worker(url, { type: "module" });
  let timer;
  try {
    await new Promise((resolve, reject) => {
      let armed = false;
      timer = setTimeout(() => reject(new Error("Worker timed out")), 10000);
      worker.onerror = event => reject(new Error(event.message || "Worker failed to load"));
      worker.onmessage = ({ data }) => {
        if (crash && data === "armed") {
          armed = true;
        } else if (crash ? armed && data === "trapped" : data === "recovered") {
          resolve();
        } else {
          reject(new Error(data.failure ?? "Unexpected Worker response: " + data));
        }
      };
      worker.postMessage(crash);
    });
  } finally {
    clearTimeout(timer);
    worker.terminate();
  }
}

export async function test() {
  await exercise(true);
  await exercise(false);
}
