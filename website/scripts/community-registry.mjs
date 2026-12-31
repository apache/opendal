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
const REQUEST_DELAY_MS = 120;
const REQUEST_TIMEOUT_MS = 15_000;

export function pickLatestVersion(crateData) {
  const crate = crateData?.crate;
  if (!crate) return null;
  if (crate.max_stable_version) return crate.max_stable_version;
  const versions = Array.isArray(crateData.versions) ? crateData.versions : [];
  const active = versions.find((v) => !v.yanked);
  if (active?.num) return active.num;
  return crate.max_version || null;
}

export function extractOpendalDep(depsData) {
  const deps = Array.isArray(depsData?.dependencies)
    ? depsData.dependencies
    : [];
  const normal = deps.filter((d) => !d.kind || d.kind === "normal");
  const core = normal.find((d) => d.crate_id === "opendal-core");
  if (core?.req) return { crate: "opendal-core", req: core.req };
  const facade = normal.find((d) => d.crate_id === "opendal");
  if (facade?.req) return { crate: "opendal", req: facade.req };
  return null;
}

export function formatCompatibleOpendal(dep) {
  if (!dep?.crate || !dep?.req) return null;
  const trimmed = dep.req.trim();
  // Simplify standard 0.x caret bounds like "^0.60.0" or "^0.60" to "0.60".
  const zeroMinor = /^\^?(0\.\d+)(?:\.0)?$/.exec(trimmed);
  if (zeroMinor) return `${dep.crate} ${zeroMinor[1]}`;
  // Simplify standard >=1.x caret bounds like "^1.2.0" to "1.2".
  const majorMinor = /^\^?([1-9]\d*\.\d+)(?:\.0)?$/.exec(trimmed);
  if (majorMinor) return `${dep.crate} ${majorMinor[1]}`;
  return `${dep.crate} ${trimmed}`;
}

export function toCargoReq(version) {
  const zeroMinor = /^(0\.\d+)\.\d+$/.exec(version);
  if (zeroMinor) return zeroMinor[1];
  const majorMinor = /^([1-9]\d*\.\d+)\.\d+$/.exec(version);
  if (majorMinor) return majorMinor[1];
  return version;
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

async function fetchJson(url) {
  const response = await fetch(url, {
    headers: { "User-Agent": USER_AGENT, Accept: "application/json" },
    signal: AbortSignal.timeout(REQUEST_TIMEOUT_MS),
  });
  if (response.status === 404) return null;
  if (!response.ok) {
    throw new Error(`HTTP ${response.status} for ${url}`);
  }
  return response.json();
}

async function queryCrate(coordinate) {
  const base = `https://crates.io/api/v1/crates/${encodeURIComponent(coordinate)}`;
  const crateData = await fetchJson(base);
  if (!crateData) return null;
  const version = pickLatestVersion(crateData);
  if (!version) return null;
  const depsData = await fetchJson(
    `${base}/${encodeURIComponent(version)}/dependencies`
  );
  const opendalDep = extractOpendalDep(depsData);
  const compatibleOpendal = formatCompatibleOpendal(opendalDep);
  return {
    published: true,
    version,
    ...(compatibleOpendal ? { compatibleOpendal } : {}),
    ...(opendalDep ? { opendalDep } : {}),
  };
}

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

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
          `[community-registry] skipping ${coordinate}: no published release found on crates.io`
        );
      }
    } catch (error) {
      failed += 1;
      console.warn(`[community-registry] skipping ${coordinate}: ${error.message}`);
    }
    await sleep(REQUEST_DELAY_MS);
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
