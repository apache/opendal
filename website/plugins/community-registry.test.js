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

test("community-registry helpers pick versions and format opendal compatibility", async () => {
  const {
    extractOpendalDep,
    formatCompatibleOpendal,
    pickLatestVersion,
  } = await import("../scripts/community-registry.mjs");

  assert.equal(
    pickLatestVersion({
      crate: { max_stable_version: "0.61.2", max_version: "0.62.0-rc.1" },
    }),
    "0.61.2"
  );
  assert.equal(
    pickLatestVersion({
      crate: { max_stable_version: null, max_version: "0.61.0-alpha.2" },
      versions: [
        { num: "0.61.0-alpha.2", yanked: true },
        { num: "0.61.0-alpha.1", yanked: false },
      ],
    }),
    "0.61.0-alpha.1"
  );

  assert.deepEqual(
    extractOpendalDep({
      dependencies: [
        { crate_id: "opendal", req: "^0.60.0", kind: "dev" },
        { crate_id: "opendal-core", req: "^0.61.0", kind: "normal" },
      ],
    }),
    { crate: "opendal-core", req: "^0.61.0" }
  );
  assert.deepEqual(
    extractOpendalDep({
      dependencies: [{ crate_id: "opendal", req: "^0.55.0", kind: "normal" }],
    }),
    { crate: "opendal", req: "^0.55.0" }
  );

  assert.equal(
    formatCompatibleOpendal({ crate: "opendal-core", req: "^0.61.0" }),
    "opendal-core 0.61"
  );
  assert.equal(
    formatCompatibleOpendal({ crate: "opendal-core", req: ">=0.60, <0.62" }),
    "opendal-core >=0.60, <0.62"
  );
});

test("applyRegistryOverlay updates version, compatibility, and Cargo.toml block while keeping verifiedVersion", () => {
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
      readme: "https://github.com/opendal-contrib/opendal-service-etcd/blob/main/README.md",
      registry: "https://crates.io/crates/opendal-service-etcd",
    },
    installation: [
      "Depend on `opendal-service-etcd`:",
      {
        language: "toml",
        title: "Cargo.toml",
        code: '[dependencies]\nopendal-core = "0.60"\nopendal-service-etcd = "0.60"',
      },
    ],
  };

  const updated = applyRegistryOverlay(entry, {
    packages: {
      "opendal-service-etcd": {
        published: true,
        version: "0.61.3",
        compatibleOpendal: "opendal-core 0.61",
        opendalDep: { crate: "opendal-core", req: "^0.61.0" },
      },
    },
  });

  assert.equal(updated.package.version, "0.61.3");
  assert.equal(updated.compatibleOpendal, "opendal-core 0.61");
  assert.equal(updated.verifiedVersion, "0.60.0");
  assert.equal(
    updated.installation[1].code,
    '[dependencies]\nopendal-core = "0.61"\nopendal-service-etcd = "0.61"'
  );
  // Original entry stays untouched.
  assert.equal(entry.package.version, "0.60.0");
});

test("applyRegistryOverlay promotes newly published crates and degrades cleanly when cache is missing", (t) => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "opendal-reg-"));
  t.after(() => fs.rmSync(dir, { recursive: true, force: true }));
  assert.equal(loadRegistryOverlay(path.join(dir, "missing.json")), null);

  const unpublished = {
    scheme: "aistore",
    verifiedVersion: "unreleased",
    compatibleOpendal: "opendal-core 0.60",
    package: {
      ecosystem: "crates.io",
      coordinate: "opendal-service-aistore",
      published: false,
    },
    links: {
      repo: "https://github.com/opendal-contrib/opendal-service-aistore",
    },
    installation: [{ language: "shell", code: "cargo add opendal-service-aistore" }],
  };

  const unchanged = applyRegistryOverlay(unpublished, null);
  assert.equal(unchanged.package.published, false);

  const promoted = applyRegistryOverlay(unpublished, {
    packages: {
      "opendal-service-aistore": {
        published: true,
        version: "0.1.0",
        compatibleOpendal: "opendal-core 0.61",
        opendalDep: { crate: "opendal-core", req: "^0.61.0" },
      },
    },
  });
  assert.equal(promoted.package.published, true);
  assert.equal(promoted.package.version, "0.1.0");
  assert.equal(promoted.compatibleOpendal, "opendal-core 0.61");
  assert.equal(
    promoted.links.registry,
    "https://crates.io/crates/opendal-service-aistore"
  );
});
