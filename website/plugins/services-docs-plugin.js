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

// Built-in services have generated configuration and per-language examples.
// Community services supply their own installation and quickstart blocks.
const path = require("node:path");
const fs = require("node:fs");
const {
  DEFAULT_REGISTRY_FILE,
  REGISTRIES,
  applyRegistryOverlay,
  loadRegistryOverlay,
  validateCommunityEntry,
} = require("./community-entry");

const communityDir = path.resolve(__dirname, "../data/services");
const catalogPath = require.resolve("../data/service-catalog");

function validateMetadata(scheme, entry, categories) {
  if (!Object.hasOwn(categories, entry.category)) {
    throw new Error(`${scheme}: unknown service category "${entry.category}"`);
  }
  if (typeof entry.title !== "string" || !entry.title.trim()) {
    throw new Error(`${scheme}: missing service title`);
  }
  if (entry.icon && !fs.existsSync(path.join(__dirname, "../static/img/services", entry.icon))) {
    throw new Error(`${scheme}: missing icon ${entry.icon}`);
  }
}

function loadCommunityServices(registry = loadRegistryOverlay()) {
  return fs.readdirSync(communityDir)
    .filter((file) => file.endsWith(".js"))
    .map((file) => {
      const filename = path.join(communityDir, file);
      delete require.cache[require.resolve(filename)];
      const entry = require(filename);
      const errors = validateCommunityEntry(entry);
      if (!/^[a-z][a-z0-9-]*$/.test(entry.scheme) || file !== `${entry.scheme}.js`) {
        errors.push("scheme must match the lowercase file name");
      }
      if (errors.length) throw new Error(`${file}:\n  - ${errors.join("\n  - ")}`);
      return applyRegistryOverlay(entry, registry);
    });
}

// Join path segments under the site's baseUrl, collapsing duplicate slashes.
// Avoids depending on @docusaurus/utils, which pnpm does not hoist to a place
// resolvable from this plugin file.
function joinUrl(parts) {
  const joined = parts.join("/").replace(/\/{2,}/g, "/");
  return joined.startsWith("/") ? joined : `/${joined}`;
}

module.exports = function servicesDocsPlugin(context) {
  const { baseUrl } = context;

  return {
    name: "opendal-services-docs",

    getPathsToWatch() {
      return [
        catalogPath,
        path.join(communityDir, "*.js"),
        DEFAULT_REGISTRY_FILE,
        path.resolve(__dirname, "../data/services.json"),
        path.resolve(__dirname, "../data/capabilities.json"),
      ];
    },

    async loadContent() {
      const servicesPath = path.resolve(__dirname, "../data/services.json");
      const capabilitiesPath = path.resolve(
        __dirname,
        "../data/capabilities.json"
      );
      delete require.cache[catalogPath];
      const { builtins, categories } = require(catalogPath);
      const servicesData = JSON.parse(fs.readFileSync(servicesPath, "utf8"));
      const schemes = new Set(servicesData.services.map((s) => s.scheme));
      const presets = servicesData.services.find((s) => s.scheme === "s3").providers.preset_schemes;
      for (const service of servicesData.services) {
        const { scheme } = service;
        const feature = presets.includes(scheme) ? "s3" : scheme;
        service.feature = scheme === "memory" ? null : `services-${feature}`;
        if (feature === "s3") {
          service.versionNote = `These examples target Rust 0.61 (upcoming) and corresponding binding builds. In Rust 0.60, enable \`services-${scheme}\`.`;
          if (scheme === "s3") {
            service.versionNote += " For S3-compatible stores, set `endpoint` and `region` explicitly. Older builds can ignore `provider` and send requests to AWS.";
          }
        }
      }
      for (const scheme of schemes) {
        if (!Object.hasOwn(builtins, scheme)) throw new Error(`${scheme}: missing service metadata`);
        validateMetadata(scheme, builtins[scheme], categories);
      }
      for (const scheme of Object.keys(builtins)) {
        if (!schemes.has(scheme)) throw new Error(`${scheme}: unknown built-in service`);
      }
      const community = loadCommunityServices();
      for (const entry of community) {
        if (schemes.has(entry.scheme) || entry.scheme === "capabilities") {
          throw new Error(`${entry.scheme}: duplicate service route`);
        }
        validateMetadata(entry.scheme, entry, categories);
      }
      return {
        builtins,
        categories,
        community,
        servicesData,
        capabilitiesData: JSON.parse(fs.readFileSync(capabilitiesPath, "utf8")),
      };
    },

    async contentLoaded({ content, actions }) {
      const { createData, addRoute } = actions;
      const { servicesData, capabilitiesData, builtins, categories, community } = content;
      const { bindings, services } = servicesData;

      const indexComponent =
        "@site/src/components/services/ServicesIndex.jsx";
      const pageComponent = "@site/src/components/services/ServicePage.jsx";
      const capabilitiesComponent =
        "@site/src/components/services/CapabilitiesPage.jsx";

      const capabilityByScheme = Object.fromEntries(
        capabilitiesData.services.map((s) => [s.scheme, s])
      );

      // The index only needs a slim summary per service, not full snippets.
      const summary = services.map(({ scheme }) => ({
        scheme,
        source: "builtin",
        ...builtins[scheme],
      }));
      for (const { scheme, category, title, icon, maintainer, language } of community) {
        summary.push({ scheme, category, title, icon, maintainer, language, source: "community" });
      }
      summary.sort((a, b) => a.scheme.localeCompare(b.scheme));
      const indexData = await createData(
        "services-index.json",
        JSON.stringify({
          categories,
          services: summary,
          capabilityServiceCount: capabilitiesData.services.length,
          capabilityFieldCount: capabilitiesData.fields.length,
        })
      );
      addRoute({
        path: joinUrl([baseUrl, "services"]),
        component: indexComponent,
        modules: { data: indexData },
        exact: true,
      });

      const matrixData = await createData(
        "services-capabilities.json",
        JSON.stringify(capabilitiesData)
      );
      addRoute({
        path: joinUrl([baseUrl, "services", "capabilities"]),
        component: capabilitiesComponent,
        modules: { data: matrixData },
        exact: true,
      });

      for (const entry of community) {
        const data = await createData(
          `service-${entry.scheme}.json`,
          JSON.stringify({
            entry,
            category: categories[entry.category],
            registry: REGISTRIES[entry.package.ecosystem],
          })
        );
        addRoute({
          path: joinUrl([baseUrl, "services", entry.scheme]),
          component: "@site/src/components/services/CommunityServicePage.jsx",
          modules: { data },
          exact: true,
        });
      }

      for (const service of services) {
        const data = await createData(
          `service-${service.scheme}.json`,
          JSON.stringify({
            bindings,
            service: { ...service, title: builtins[service.scheme].title },
            capability: capabilityByScheme[service.scheme] || null,
            capabilityGroups: capabilitiesData.groups.filter(
              (g) => g.id !== "summary"
            ),
            capabilityFields: capabilitiesData.fields,
          })
        );
        addRoute({
          path: joinUrl([baseUrl, "services", service.scheme]),
          component: pageComponent,
          modules: { data },
          exact: true,
        });
        for (const example of service.examples) {
          addRoute({
            path: joinUrl([
              baseUrl,
              "services",
              service.scheme,
              example.binding,
            ]),
            component: pageComponent,
            modules: { data },
            exact: true,
          });
        }
      }
    },
  };
};

module.exports.loadCommunityServices = loadCommunityServices;
