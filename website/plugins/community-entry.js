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

const LANGUAGES = require("../data/bindings");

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
  if (typeof pkg.published !== "boolean") {
    errors.push("`package.published` must be true or false");
  } else if (pkg.published) {
    expectText(pkg.version, "package.version");
    expectHttps(links.registry, "links.registry");
  } else {
    // An unpublished project must not show a version a reader could install.
    if (pkg.version !== undefined) {
      errors.push("`package.version` must be omitted while `package.published` is false");
    }
    if (entry.verifiedVersion !== "unreleased") {
      errors.push("`verifiedVersion` must be `unreleased` while `package.published` is false");
    }
  }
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

module.exports = { REGISTRIES, validateCommunityEntry };
