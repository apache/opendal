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
const { KINDS, REGISTRIES, loadEcosystem } = require("./ecosystem-docs-plugin");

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
function communitySections(entries, base) {
  return Object.entries(KINDS)
    .map(([kind, { plural }]) => {
      const matches = entries.filter((entry) => entry.kind === kind);
      if (matches.length === 0) return null;
      const lines = matches.map(({ slug, name, summary, package: pkg, links }) => {
        const release = pkg.published
          ? `${REGISTRIES[pkg.ecosystem]} \`${pkg.coordinate}\` ${pkg.version}`
          : `\`${pkg.coordinate}\`, not yet published; build from source`;
        return `- [${name}](${base}ecosystem/${slug}/): Community-maintained. ${summary} Package: ${release}. Repository: ${links.repo}`;
      });
      return [
        `## Community ${plural.toLowerCase()}`,
        "",
        "Maintained by the community outside the Apache Software Foundation. Community releases are not Apache OpenDAL releases; check each repository for supported versions.",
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
  function prepare(ctx) {
    addRustdocLlmSessions(ctx, siteConfig.baseUrl);
    const ecosystem = loadEcosystem();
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
        ...communitySections(
          ecosystem.filter((entry) => entry.language === id),
          base,
        ),
      ]);
    }
    emit("uri", "Operator URIs", [
      uri,
      read("../rust/core/src/docs/specs/operator-configuration.md"),
    ]);
    ctx.llmConfig.llmStdConfig.sessions.unshift(
      {
        sessionName: "Task guides",
        source: "normal",
        items,
      },
      {
        sessionName: "Community ecosystem",
        source: "normal",
        items: [
          {
            title: "Ecosystem",
            link: `${base}ecosystem/`,
            description:
              "Community-maintained integrations and services, maintained outside the Apache Software Foundation and not Apache OpenDAL releases.",
          },
        ],
      },
    );
  }

  const [config] = options.llmConfigs;
  return llmsBuilder(context, {
    ...options,
    llmConfigs: [{ ...config, hooks: { "generate:prepare": prepare } }],
  });
};
