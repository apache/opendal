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

// Generates the `/ecosystem` section from `data/ecosystem/<slug>.js`. Each
// module exports one community-maintained project: structured fields plus the
// `installation` and `quickstart` blocks. The plugin validates every module,
// registers the index and one detail route per project, and publishes slim
// cards as global data for language guides and the landing page.
// `plugins/llms.js` reuses `loadEcosystem` for
// the per-language llms files. See `data/ecosystem/README.md` for the format.

const fs = require("node:fs");
const path = require("node:path");

const {
  DEFAULT_REGISTRY_FILE,
  REGISTRIES,
  applyRegistryOverlay,
  loadRegistryOverlay,
  validateCommunityEntry,
} = require("./community-entry");

const ECOSYSTEM_DIR = path.resolve(__dirname, "../data/ecosystem");

const KINDS = {
  integration: { label: "Integration", plural: "Integrations" },
  extension: { label: "Extension", plural: "Extensions" },
  tool: { label: "Tool", plural: "Tools" },
};

// Join path segments under the site's baseUrl, collapsing duplicate slashes.
function joinUrl(parts) {
  const joined = parts.join("/").replace(/\/{2,}/g, "/");
  return joined.startsWith("/") ? joined : `/${joined}`;
}

function loadEntry(file, registry) {
  // Drop the cached module so `docusaurus start` picks up edits.
  delete require.cache[require.resolve(file)];
  const entry = require(file);
  const slug = path.basename(file, ".js");
  const errors = validateCommunityEntry(entry);
  if (entry.name !== slug) {
    errors.push(`\`name\` must equal the file name \`${slug}\``);
  }
  if (!Object.hasOwn(KINDS, entry.kind)) {
    errors.push(`\`kind\` must be one of ${Object.keys(KINDS).join(", ")}`);
  }
  if (errors.length > 0) {
    throw new Error(`${path.basename(file)}:\n  - ${errors.join("\n  - ")}`);
  }
  return { slug, ...applyRegistryOverlay(entry, registry) };
}

// Loads and validates every project module, sorted by name.
function loadEcosystem(dir = ECOSYSTEM_DIR, registry = loadRegistryOverlay()) {
  return fs
    .readdirSync(dir)
    .filter((file) => file.endsWith(".js"))
    .map((file) => loadEntry(path.join(dir, file), registry))
    .sort((a, b) => a.name.localeCompare(b.name));
}

// The fields every listing surface needs; detail pages get the full entry.
function toCard(entry) {
  const { slug, name, title, kind, language, maintainer, summary } = entry;
  return {
    slug,
    name,
    title,
    kind,
    language,
    maintainer,
    summary,
    verifiedVersion: entry.verifiedVersion,
    compatibleOpendal: entry.compatibleOpendal,
    package: entry.package,
  };
}

function ecosystemDocsPlugin(context) {
  const { baseUrl } = context;

  return {
    name: "opendal-ecosystem-docs",

    getPathsToWatch() {
      return [path.join(ECOSYSTEM_DIR, "*.js"), DEFAULT_REGISTRY_FILE];
    },

    async loadContent() {
      return loadEcosystem();
    },

    async contentLoaded({ content: entries, actions }) {
      const { addRoute, createData, setGlobalData } = actions;

      setGlobalData({
        kinds: KINDS,
        registries: REGISTRIES,
        entries: entries.map(toCard),
      });

      addRoute({
        path: joinUrl([baseUrl, "ecosystem"]),
        component: "@site/src/components/ecosystem/EcosystemIndex.jsx",
        exact: true,
      });

      for (const entry of entries) {
        const data = await createData(`ecosystem-${entry.slug}.json`, JSON.stringify(entry));
        addRoute({
          path: joinUrl([baseUrl, "ecosystem", entry.slug]),
          component: "@site/src/components/ecosystem/EcosystemPage.jsx",
          modules: { data },
          exact: true,
        });
      }
    },
  };
}

module.exports = ecosystemDocsPlugin;
module.exports.loadEcosystem = loadEcosystem;
module.exports.KINDS = KINDS;
module.exports.toCard = toCard;
