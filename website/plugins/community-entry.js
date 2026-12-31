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

const fs = require("node:fs");
const path = require("node:path");
const semver = require("semver");
const LANGUAGES = require("../data/bindings");

const DEFAULT_REGISTRY_FILE = path.resolve(
  __dirname,
  "../.cache/community-registry/registry.json"
);

const REGISTRIES = {
  "crates.io": "crates.io",
  maven: "Maven Central",
  pypi: "PyPI",
};

const OPTIONAL_LINKS = ["registry", "docs", "releases", "issues"];
const QUICKSTART_MAX_LINES = 15;

const isText = (value) => typeof value === "string" && value.trim().length > 0;
const isHttps = (value) => typeof value === "string" && /^https:\/\/\S+$/.test(value);

// A block is either a paragraph string (with optional `code` spans) or a code
// block `{ language, title?, code }`.
function validateBlocks(blocks, field, errors) {
  if (!Array.isArray(blocks) || blocks.length === 0) {
    errors.push(`\`${field}\` must be a non-empty array of blocks`);
    return;
  }
  blocks.forEach((block, index) => {
    const where = `${field}[${index}]`;
    if (typeof block === "string") {
      if (!isText(block)) errors.push(`\`${where}\` must be a non-empty paragraph`);
      return;
    }
    if (!block || !isText(block.language) || !isText(block.code)) {
      errors.push(`\`${where}\` must be a paragraph string or { language, code }`);
    }
    if (block && block.title !== undefined && !isText(block.title)) {
      errors.push(`\`${where}.title\` must be a non-empty string`);
    }
  });
  if (!blocks.some((block) => typeof block === "object")) {
    errors.push(`\`${field}\` must contain a code block`);
  }
}

// Returns every problem so contributors can fix a file in one pass instead of
// one build failure at a time.
function validateCommunityEntry(entry) {
  const errors = [];
  const expectText = (value, field) => {
    if (!isText(value)) errors.push(`\`${field}\` must be a non-empty string`);
  };
  const expectHttps = (value, field) => {
    if (!isHttps(value)) errors.push(`\`${field}\` must be an https:// URL`);
  };

  expectText(entry.title, "title");
  expectText(entry.summary, "summary");
  expectText(entry.maintainer, "maintainer");
  expectText(entry.verifiedVersion, "verifiedVersion");
  if (isText(entry.verifiedVersion) && entry.verifiedVersion.trim().toLowerCase() === "unreleased") {
    errors.push(
      "`verifiedVersion` must be a published release version (unpublished projects are not listed)"
    );
  }
  expectText(entry.compatibleOpendal, "compatibleOpendal");
  if (!Object.hasOwn(LANGUAGES, entry.language)) {
    errors.push(`\`language\` must be one of ${Object.keys(LANGUAGES).join(", ")}`);
  }
  if (entry.status !== "community") {
    errors.push("`status` must be `community`");
  }

  const pkg = entry.package || {};
  const links = entry.links || {};
  if (!Object.hasOwn(REGISTRIES, pkg.ecosystem)) {
    errors.push(`\`package.ecosystem\` must be one of ${Object.keys(REGISTRIES).join(", ")}`);
  }
  expectText(pkg.coordinate, "package.coordinate");
  if (pkg.published !== true) {
    errors.push("`package.published` must be true (only published packages can be listed)");
  }
  expectText(pkg.version, "package.version");
  expectHttps(links.registry, "links.registry");
  if (pkg.note !== undefined) expectText(pkg.note, "package.note");

  expectHttps(links.repo, "links.repo");
  expectHttps(links.readme, "links.readme");
  for (const key of OPTIONAL_LINKS) {
    if (links[key] !== undefined) expectHttps(links[key], `links.${key}`);
  }
  if (!Array.isArray(links.files) || links.files.length === 0) {
    errors.push("`links.files` must list at least one upstream file");
  } else {
    links.files.forEach((file, index) => {
      expectText(file && file.label, `links.files[${index}].label`);
      expectHttps(file && file.url, `links.files[${index}].url`);
    });
  }

  validateBlocks(entry.installation, "installation", errors);
  validateBlocks(entry.quickstart, "quickstart", errors);
  if (Array.isArray(entry.quickstart)) {
    const lines = entry.quickstart
      .filter((block) => block && typeof block.code === "string")
      .flatMap((block) => block.code.split("\n"))
      .filter((line) => line.trim().length > 0).length;
    if (lines > QUICKSTART_MAX_LINES) {
      errors.push(
        `\`quickstart\` has ${lines} non-blank code lines; keep it at ${QUICKSTART_MAX_LINES} or fewer`
      );
    }
  }
  return errors;
}

// A version without its own dependency is not a usable registry update.
function isRegistryRelease(info) {
  const dep = info?.opendalDep;
  if (info?.published !== true || !isText(info.version) || !semver.valid(info.version)) {
    return false;
  }
  if (dep?.crate !== "opendal-core" && dep?.crate !== "opendal") return false;
  // Cargo separates comparators with commas. Preserve the original bounds.
  return isText(dep.req) && dep.req.split(",").every(
    (part) => part.trim() && semver.validRange(part) !== null
  );
}

function replaceTomlCrateVersion(code, crateName, nextReq) {
  if (!isText(crateName) || !isText(nextReq)) return code;
  const escaped = crateName.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
  // Match either `crate = "0.60"` or `crate = { version = "0.60", ... }`.
  return code
    .replace(
      new RegExp(`(^\\s*${escaped}\\s*=\\s*)"[^"]+"`, "gm"),
      `$1"${nextReq}"`
    )
    .replace(
      new RegExp(`(^\\s*${escaped}\\s*=\\s*\\{[^\\n]*\\bversion\\s*=\\s*)"[^"]+"`, "gm"),
      `$1"${nextReq}"`
    );
}

function loadRegistryOverlay(file = DEFAULT_REGISTRY_FILE) {
  if (!file || !fs.existsSync(file)) return null;
  try {
    return JSON.parse(fs.readFileSync(file, "utf8"));
  } catch (error) {
    console.warn(`[community-entry] ignoring unreadable ${file}: ${error.message}`);
    return null;
  }
}

// Applies cached registry metadata (written by `pnpm community-registry`) onto
// a validated community entry without mutating the source module.
function applyRegistryOverlay(entry, overlay) {
  const pkg = entry?.package;
  if (!pkg || pkg.ecosystem !== "crates.io") return entry;
  const live = overlay?.packages?.[pkg.coordinate];
  const allYanked = live?.allYanked === true;
  const verifiedYanked = Array.isArray(live?.yankedVersions) &&
    live.yankedVersions.includes(entry.verifiedVersion);
  const complete = isRegistryRelease(live);
  if (allYanked || verifiedYanked) {
    const version = !allYanked && semver.valid(live.version) ? live.version : null;
    const examplesUnavailable = allYanked
      ? "All releases have been yanked from crates.io."
      : `The verified release ${entry.verifiedVersion} was yanked from crates.io.`;
    return {
      ...entry,
      package: { ...pkg, version, allYanked, examplesUnavailable },
      compatibleOpendal: version && complete
        ? `${live.opendalDep.crate} ${live.opendalDep.req}`
        : null,
      installation: [examplesUnavailable],
      quickstart: ["No verified quickstart is available for an active release."],
    };
  }
  if (!complete) return entry;

  // The index cannot verify the quickstart, its prose or its other crates.
  // Keep them together and prevent Cargo from floating to a newer patch.
  const installation = entry.installation.map((block) => {
    if (block.language !== "toml") return block;
    return {
      ...block,
      code: replaceTomlCrateVersion(block.code, pkg.coordinate, `=${entry.verifiedVersion}`),
    };
  });
  const { crate, req } = live.opendalDep;
  return {
    ...entry,
    package: { ...pkg, version: live.version },
    compatibleOpendal: `${crate} ${req}`,
    installation,
  };
}

module.exports = {
  DEFAULT_REGISTRY_FILE,
  REGISTRIES,
  applyRegistryOverlay,
  isRegistryRelease,
  loadRegistryOverlay,
  validateCommunityEntry,
};
