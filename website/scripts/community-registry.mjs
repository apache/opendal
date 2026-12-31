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

// Fetches latest published versions and OpenDAL core compatibility requirements
// for community crates listed under website/data/{services,ecosystem}/*.js and
// writes website/.cache/community-registry/registry.json.
//
// Builds without that cache file continue using the static metadata in the data
// modules, matching `pnpm contributors`.

import fs from "node:fs";
import path from "node:path";
import { createRequire } from "node:module";
import { fileURLToPath } from "node:url";
import semver from "semver";
import { isRegistryRelease } from "../plugins/community-entry.js";

const require = createRequire(import.meta.url);
const __dirname = path.dirname(fileURLToPath(import.meta.url));
const WEBSITE_DIR = path.resolve(__dirname, "..");
const OUTPUT_FILE = path.join(
  WEBSITE_DIR,
  ".cache",
  "community-registry",
  "registry.json"
);

const USER_AGENT =
  "apache-opendal-website (+https://github.com/apache/opendal)";
const REQUEST_TIMEOUT_MS = 15_000;

// Cargo's sparse index returns one JSON line per release, including its
// dependencies and yank status. Prefer stable releases, then prereleases.
export function selectRelease(coordinate, index) {
  const versions = index.trim().split("\n").map((line) => JSON.parse(line));
  for (const v of versions) {
    if (v.name !== coordinate || !semver.valid(v.vers) || typeof v.yanked !== "boolean") {
      return null;
    }
  }
  const active = versions.filter((v) => !v.yanked)
    .sort((a, b) => semver.rcompare(a.vers, b.vers));
  const latest = active.find((v) => !semver.prerelease(v.vers)) ?? active[0];
  if (!latest) return { allYanked: true };

  // Keep yank evidence even when the active release lacks a usable requirement.
  const yankedVersions = versions.filter((v) => v.yanked).map((v) => v.vers);
  const info = { published: true, version: latest.vers, yankedVersions };
  const normal = Array.isArray(latest.deps)
    ? latest.deps.filter((d) => d?.kind === "normal")
    : [];
  for (const crate of ["opendal-core", "opendal"]) {
    const deps = normal.filter((d) => (d.package ?? d.name) === crate);
    if (!deps.length) continue;
    // Different target-specific bounds cannot be represented by one requirement.
    const req = deps[0].req;
    if (deps.some((d) => d.req !== req)) break;
    const release = { ...info, opendalDep: { crate, req } };
    if (isRegistryRelease(release)) return release;
    break;
  }
  return yankedVersions.length ? info : null;
}

function collectCratesIoCoordinates(websiteDir = WEBSITE_DIR) {
  const coords = new Set();
  for (const sub of ["data/services", "data/ecosystem"]) {
    const dir = path.join(websiteDir, sub);
    if (!fs.existsSync(dir)) continue;
    for (const file of fs.readdirSync(dir)) {
      if (!file.endsWith(".js")) continue;
      const full = path.join(dir, file);
      delete require.cache[require.resolve(full)];
      const entry = require(full);
      if (entry?.package?.ecosystem === "crates.io" && entry.package.coordinate) {
        coords.add(entry.package.coordinate);
      }
    }
  }
  return [...coords].sort();
}

async function queryCrate(coordinate) {
  const name = coordinate.toLowerCase();
  const prefix = name.length <= 2 ? name.length
    : name.length === 3 ? `3/${name[0]}`
    : `${name.slice(0, 2)}/${name.slice(2, 4)}`;
  const response = await fetch(`https://index.crates.io/${prefix}/${name}`, {
    headers: { "User-Agent": USER_AGENT },
    signal: AbortSignal.timeout(REQUEST_TIMEOUT_MS),
  });
  if (!response.ok) throw new Error(`HTTP ${response.status}`);
  return selectRelease(coordinate, await response.text());
}

export async function run(websiteDir = WEBSITE_DIR, outputFile = OUTPUT_FILE) {
  const coordinates = collectCratesIoCoordinates(websiteDir);
  const packages = {};
  let failed = 0;

  for (const coordinate of coordinates) {
    try {
      const info = await queryCrate(coordinate);
      if (info) {
        packages[coordinate] = info;
      } else {
        failed += 1;
        console.warn(
          `[community-registry] skipping ${coordinate}: no usable release and OpenDAL dependency`
        );
      }
    } catch (error) {
      failed += 1;
      console.warn(`[community-registry] skipping ${coordinate}: ${error.message}`);
    }
  }

  fs.mkdirSync(path.dirname(outputFile), { recursive: true });
  const payload = {
    generatedAt: new Date().toISOString(),
    packages,
  };
  fs.writeFileSync(outputFile, `${JSON.stringify(payload, null, 2)}\n`);
  console.log(
    `[community-registry] wrote ${Object.keys(packages).length}/${coordinates.length} packages to ${path.relative(websiteDir, outputFile)}` +
      (failed ? ` (${failed} failed)` : "")
  );
}

if (
  process.argv[1] &&
  path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)
) {
  run().catch((error) => {
    console.error(`[community-registry] ${error.message}`);
    process.exitCode = 1;
  });
}
