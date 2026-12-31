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

const assert = require("node:assert/strict");
const fs = require("node:fs");
const os = require("node:os");
const path = require("node:path");
const test = require("node:test");
const {
  applyRegistryOverlay,
  loadRegistryOverlay,
} = require("./community-entry");

test("the sparse index selects the latest active stable release and its own normal dependency", async () => {
  const { selectRelease } = await import("../scripts/community-registry.mjs");
  const name = "example";
  const dep = { name: "opendal", kind: "normal", req: ">=0.60, <0.62" };
  const release = (vers, deps = [dep], yanked = false) =>
    JSON.stringify({ name, vers, deps, yanked });
  const latest = release("0.61.10", [
    { name: "opendal-core", kind: "dev", req: "^0.50" },
    { name: "storage", package: "opendal-core", kind: "normal", req: "^0.61.1" },
  ]);
  const versions = [
    release("0.61.2"), latest, release("0.62.0-rc.1"), release("0.62.0", [], true),
  ];
  for (const rows of [versions, [...versions].reverse()]) {
    assert.deepEqual(selectRelease(name, rows.join("\n")), {
      published: true,
      version: "0.61.10",
      opendalDep: { crate: "opendal-core", req: "^0.61.1" },
    });
  }
  const pre = selectRelease(name, [
    release("0.61.0-alpha.2", [], true), release("0.61.0-alpha.1"),
  ].join("\n"));
  assert.equal(pre.version, "0.61.0-alpha.1");
  assert.deepEqual(pre.opendalDep, { crate: "opendal", req: ">=0.60, <0.62" });
  assert.equal(selectRelease(name, release("1.0.0", [], true)), null);
  for (const deps of [null, [], [{ ...dep, kind: "build" }], [{ ...dep, req: "bad" }]]) {
    assert.equal(selectRelease(name, latest + "\n" + release("1.0.0", deps)), null);
  }
});

test("live requirements stay separate from verified Cargo examples and their supporting crates", () => {
  const { parse } = require("smol-toml");
  for (const entry of [
    require("../data/services/etcd"),
    require("../data/services/hf3fs"),
    require("../data/ecosystem/opendal-http-transport-cyper"),
    require("../data/ecosystem/dav-server-opendalfs"),
    require("../data/ecosystem/object_store_opendal"),
    require("../data/ecosystem/parquet_opendal"),
  ]) {
    const original = structuredClone(entry);
    const { coordinate } = entry.package;
    const crate = entry.compatibleOpendal.split(" ")[0];
    const updated = applyRegistryOverlay(entry, {
      packages: {
        [coordinate]: {
          published: true,
          version: "1.2.3",
          opendalDep: { crate, req: "^0.61.1" },
        },
      },
    });
    assert.equal(updated.package.version, "1.2.3");
    assert.equal(updated.compatibleOpendal, `${crate} ^0.61.1`);
    assert.equal(updated.verifiedVersion, original.verifiedVersion);
    assert.deepEqual(updated.quickstart, original.quickstart);
    assert.equal(updated.installation[0], original.installation[0]);
    const expected = parse(original.installation[1].code).dependencies;
    if (coordinate === "opendal-http-transport-cyper") {
      assert.ok(expected["opendal-service-http"], "the quickstart imports opendal_service_http");
    }
    expected[coordinate] = `=${original.verifiedVersion}`;
    assert.deepEqual(parse(updated.installation[1].code).dependencies, expected, coordinate);
    assert.deepEqual(entry, original);
  }
});

test("applyRegistryOverlay degrades cleanly when cache is missing or package is non-crates.io", (t) => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "opendal-reg-"));
  t.after(() => fs.rmSync(dir, { recursive: true, force: true }));
  assert.equal(loadRegistryOverlay(path.join(dir, "missing.json")), null);

  const entry = {
    scheme: "etcd",
    verifiedVersion: "0.60.0",
    compatibleOpendal: "opendal-core 0.60",
    package: {
      ecosystem: "crates.io",
      coordinate: "opendal-service-etcd",
      version: "0.60.0",
      published: true,
    },
    links: {
      repo: "https://github.com/opendal-contrib/opendal-service-etcd",
      registry: "https://crates.io/crates/opendal-service-etcd",
    },
    installation: [{ language: "toml", code: 'opendal-service-etcd = "0.60"' }],
  };

  assert.strictEqual(applyRegistryOverlay(entry, null), entry);
  assert.strictEqual(applyRegistryOverlay(entry, { packages: {} }), entry);

  for (const opendalDep of [undefined, {}, { crate: "opendal-core", req: "bad" }]) {
    const info = { published: true, version: "1.2.3", opendalDep };
    assert.strictEqual(applyRegistryOverlay(entry, {
      packages: { [entry.package.coordinate]: info },
    }), entry);
  }

  const pypiEntry = {
    ...entry,
    package: {
      ecosystem: "pypi",
      coordinate: "opendalfs",
      version: "0.4.0",
      published: true,
    },
  };
  assert.strictEqual(
    applyRegistryOverlay(pypiEntry, {
      packages: {
        opendalfs: {
          published: true,
          version: "9.9.9",
          opendalDep: { crate: "opendal", req: "^1" },
        },
      },
    }),
    pypiEntry
  );
});
