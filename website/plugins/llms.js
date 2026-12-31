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
const llmsBuilder = require("docusaurus-plugin-llms-builder");
const { addRustdocLlmSessions } = require("../config/site-helpers");
const { publicationUrl } = require("../config/publication");
const { KINDS, loadEcosystem } = require("./ecosystem-docs-plugin");
const { REGISTRIES } = require("./community-entry");
const servicesDocs = require("./services-docs-plugin");
const { writeCatalogs } = require("./llms-catalogs");

const languages = {
  rust: ["Rust", "rust/opendal", "10-core"],
  python: ["Python", "bindings/python/python/opendal", "20-bindings/python"],
  nodejs: ["Node.js", "bindings/nodejs", "20-bindings/nodejs"],
  go: ["Go", "bindings/go", "20-bindings/go"],
  java: ["Java", "bindings/java/src/main/resources/META-INF", "20-bindings/java"],
};

function fromSection(markdown, heading) {
  const start = markdown.indexOf(`\n## ${heading}`);
  if (start < 0) throw new Error(`Missing guide section: ${heading}`);
  return markdown.slice(start + 1);
}

// One section per project kind (for example "## Community integrations"),
// one line per project, so agents can find and attribute community projects
// without mistaking them for Apache OpenDAL releases.
function communitySections(groups, language, base) {
  return groups
    .map(([heading, projects]) => {
      const matches = projects.filter((entry) => entry.language === language);
      if (matches.length === 0) return null;
      const lines = matches.map(
        ({ slug, name, scheme, summary, compatibleOpendal, verifiedVersion, package: pkg, links }) => {
          const route = scheme ? `services/${scheme}` : `ecosystem/${slug}`;
          const release = `${REGISTRIES[pkg.ecosystem]} \`${pkg.coordinate}\` ${pkg.version}`;
          return `- [${name ?? scheme}](${base}${route}/): Community-maintained. ${summary} Package: ${release} requires ${compatibleOpendal}. Examples verified with ${verifiedVersion}. Repository: ${links.repo}`;
        }
      );
      return [
        `## Community ${heading}`,
        "",
        "Maintained by the community outside the Apache Software Foundation. Community releases are not Apache OpenDAL releases, and the Apache OpenDAL PMC does not maintain, endorse, support, or handle security issues for them.",
        "",
        ...lines,
        "",
      ].join("\n");
    })
    .filter(Boolean);
}

// Reuse the builder's output directory for both build and the llms CLI.
module.exports = function llms(context, options) {
  const { siteDir, outDir, siteConfig } = context;
  // The canonical site URL stays on opendal.apache.org for every build.
  // Staging hosts vary by preview branch or RC tag, so keep links local there.
  const { baseUrl, customFields } = siteConfig;
  const base = customFields.isStaging ? baseUrl : publicationUrl(siteConfig, baseUrl);
  const read = (file) => fs.readFileSync(path.resolve(siteDir, file), "utf8");
  const origin = new URL(siteConfig.url).origin;
  async function prepare(ctx) {
    const { llmStdConfig, llmFullStdConfig } = ctx.llmConfig;
    // Docusaurus keeps the canonical host in both the sitemap and RSS feed.
    function localize(item) {
      const url = new URL(item.link);
      if (url.origin !== origin || !url.pathname.startsWith(baseUrl)) return;
      item.link = base + url.pathname.slice(baseUrl.length) + url.search + url.hash;
    }
    for (const session of llmStdConfig.sessions) {
      for (const item of session.items) {
        localize(item);
        item.title = item.title.replace(/ \| Apache OpenDAL™$/, "");
        if (session.source === "sitemap") delete item.description;
      }
    }
    llmFullStdConfig.sessions.forEach(localize);
    addRustdocLlmSessions(ctx, base);
    const services = await servicesDocs(context).loadContent();
    const ecosystem = loadEcosystem();
    const groups = Object.entries(KINDS).map(([kind, { plural }]) => [
      plural.toLowerCase(),
      ecosystem.filter((entry) => entry.kind === kind),
    ]);
    writeCatalogs({ outDir, base, full: llmFullStdConfig.sessions, services, ecosystem });
    groups.push(["services", services.community]);
    const items = [];
    function emit(id, title, parts) {
      const file = `llms-${id}.txt`;
      fs.writeFileSync(path.join(outDir, file), parts.join("\n"));
      items.push({ title, link: base + file });
    }

    const uri = read("config/operator-uri.md");
    const connection = fromSection(uri, "Configure a service");
    for (const [id, [title, dir, docs]] of Object.entries(languages)) {
      const guide = read(`../${dir}/LLMS.md`);
      const tasks = read(`docs/${docs}/04-tasks.md`);
      const route = id === "rust" ? "core" : `bindings/${id}`;
      const url = `${base}docs/${route}/`;
      emit(id, title, [
        guide,
        connection,
        `[URI options and precedence](${base}llms-uri.txt)\n`,
        "The following independent examples assume an open operator `op` and a service supporting the requested operation.\n",
        fromSection(tasks, "Read a whole file")
          .replaceAll("./05-production.md", `${url}production/`)
          .replaceAll("](#", `](${url}tasks/#`)
          .replaceAll(": /docs/", `: ${base}docs/`),
        ...communitySections(groups, id, base),
      ]);
    }
    emit("uri", "Operator URIs", [uri, read("../rust/core/src/docs/specs/operator-configuration.md")]);
    llmStdConfig.sessions.unshift(
      {
        sessionName: "Task guides",
        source: "normal",
        items,
      },
      {
        sessionName: "Compact indexes",
        source: "normal",
        items: [
          {
            title: "Services",
            link: `${base}llms-services.txt`,
            description: "Storage backends by category, features and option counts.",
          },
          {
            title: "Layers",
            link: `${base}llms-layers.txt`,
            description: "Layers by category, languages and Cargo features.",
          },
          {
            title: "Ecosystem",
            link: `${base}llms-ecosystem.txt`,
            description: "Community packages, versions and repositories.",
          },
        ],
      },
      {
        sessionName: "Directories",
        source: "normal",
        items: [
          {
            title: "Services",
            link: `${base}services/`,
            description: "Built-in storage backends and independently released community services.",
          },
          {
            title: "Layers",
            link: `${base}layers/`,
            description: "Operator layers and binding examples.",
          },
          {
            title: "Ecosystem",
            link: `${base}ecosystem/`,
            description:
              "Community integrations and tools built on OpenDAL and maintained outside the Apache Software Foundation.",
          },
        ],
      },
      {
        sessionName: "Machine-readable endpoints & URL templates",
        source: "normal",
        items: [
          {
            title: "Services JSON",
            link: `${base}llms/services.json`,
            description: `Markdown: \`${base}services/{scheme}.md\``,
          },
          {
            title: "Capabilities JSON",
            link: `${base}llms/capabilities.json`,
            description: "Declared capabilities, conditions, limits and storage hints.",
          },
          {
            title: "Layers JSON",
            link: `${base}llms/layers.json`,
            description: `Markdown: \`${base}layers/{slug}.md\``,
          },
          {
            title: "Ecosystem JSON",
            link: `${base}llms/ecosystem.json`,
            description: `Markdown: \`${base}ecosystem/{slug}.md\``,
          },
        ],
      },
    );
  }

  const [config] = options.llmConfigs;
  const sessions = config.sessions.map((session) => {
    if (!session.sitemap) return session;
    const { ignorePatterns = [], ...patterns } = session.patterns ?? {};
    return {
      ...session,
      patterns: { ...patterns, ignorePatterns: [...ignorePatterns, origin + baseUrl] },
    };
  });
  return llmsBuilder(
    { ...context, siteConfig: { ...siteConfig, url: origin } },
    {
      ...options,
      llmConfigs: [{ ...config, sessions, hooks: { "generate:prepare": prepare } }],
    },
  );
};
