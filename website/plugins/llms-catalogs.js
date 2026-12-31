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
const languages = require("../data/bindings");
const layersDocs = require("./layers-docs-plugin");
const { toCard, KINDS } = require("./ecosystem-docs-plugin");
const { REGISTRIES } = require("./community-entry");

function fence(language, code) {
  return `\`\`\`${language}\n${code.trimEnd()}\n\`\`\``;
}

function examplesMarkdown(examples) {
  return examples
    .map(({ binding, language, minimal, note, configs, extra_configs: extraConfigs }) => {
      const parts = [`### ${languages[binding].label}`, fence(language, minimal)];
      if (note) parts.push(note);
      for (const option of Object.values(configs ?? {})) {
        if (option.required) parts.push(`\`${option.name}\` is required.`);
        if (option.comments) parts.push(`\`${option.name}\` — ${option.comments}`);
      }
      if (extraConfigs?.length) {
        const rows = extraConfigs.map((c) => [
          `\`${c.name}\``,
          c.type,
          c.required ? "Yes" : "No",
          c.default != null ? `Default: \`${c.default}\`` : "—",
          c.comments,
        ]);
        parts.push(table(["Option", "Type", "Required", "Default", "Description"], rows));
      }
      return parts.join("\n\n");
    })
    .join("\n\n");
}

function table(headers, rows) {
  return [headers, headers.map(() => "---"), ...rows]
    .map(
      (row) =>
        `| ${row.map((value) => value.replaceAll("|", "\\|").replace(/\s*\n\s*/g, " ")).join(" | ")} |`,
    )
    .join("\n");
}

function configuration({ groups, configs }, { registryName } = {}) {
  if (!configs.length) return "This service takes no configuration options.";
  return groups
    .map((group) => {
      const rows = configs
        .filter((c) => c.group === group)
        .map((c) => {
          const values = [];
          if (c.default != null) values.push(`Default: \`${c.default}\``);
          if (c.example != null) values.push(`Example: \`${c.example}\``);
          if (c.values?.length) {
            values.push(`Values: ${c.values.map((v) => `\`${v}\``).join(", ")}`);
          }
          if (registryName && c.registry_key) {
            values.push(`Key: \`layer.${registryName}.${c.registry_key}\``);
          }
          const note = c.deprecated
            ? `**Deprecated${c.deprecated.since ? ` since ${c.deprecated.since}` : ""}.** ${c.deprecated.note}. `
            : "";
          return [
            `\`${c.name}\``,
            c.type,
            c.required ? "Yes" : "No",
            values.join(", ") || "—",
            note + c.comments,
          ];
        });
      return `### ${group}\n\n${table(["Key", "Type", "Required", "Default / Example", "Description"], rows)}`;
    })
    .join("\n\n");
}

function capabilitiesMarkdown(capabilities, scheme) {
  const { native, limits } = capabilities.services.find((s) => s.scheme === scheme);
  const lines = [];
  for (const { id, label } of capabilities.groups) {
    const declarations = [];
    for (const { name, group } of capabilities.fields) {
      if (group !== id) continue;
      const value = native[name];
      const limit = limits?.[name];
      if (value === true) declarations.push(`\`${name}\``);
      if (typeof value === "string") declarations.push(`\`${name}\` (${value})`);
      if (limit)
        declarations.push(
          `\`${name}\` ${limit.display}${limit.condition ? ` (${limit.condition})` : ""}`,
        );
    }
    if (declarations.length) lines.push(`- **${label}**: ${declarations.join(", ")}`);
  }
  return lines.join("\n");
}

function serviceMarkdown(service, entry, category, capabilities, base) {
  const { scheme, title, feature, url } = entry;
  const parts = [
    `# ${scheme} — ${title}`,
    `Category: ${category} · Built-in${feature ? ` (Cargo feature \`${feature}\`)` : " (always enabled)"}`,
    `[HTML](${url}) · [Capability matrix](${base}services/capabilities/)`,
  ];
  if (service.versionNote) parts.push(service.versionNote);
  parts.push(
    "## Quickstart",
    examplesMarkdown(service.examples),
    "## Configuration reference",
    configuration(service),
    "## Declared capabilities and storage hints",
    `Configuration and layers can change support. [Full matrix (JSON)](${base}llms/capabilities.json)`,
    capabilitiesMarkdown(capabilities, scheme),
  );
  if (service.providers) {
    const { preset_schemes, regional, protocol } = service.providers;
    parts.push(
      "## Compatible providers",
      `Dedicated schemes included in \`services-s3\`: ${preset_schemes.map((s) => `[${s}](${base}services/${s}.md)`).join(", ")}.`,
      table(
        ["Provider", "Default host", "Addressing"],
        regional.map((p) => [p.provider, p.default_host, p.addressing]),
      ),
      "The following providers require an explicit endpoint.",
      table(
        ["Provider", "Signing region", "Write verification"],
        protocol.map((p) => [p.provider, p.signing_region, p.write_verification]),
      ),
    );
  }
  return parts.join("\n\n");
}

function communityBlocks(blocks) {
  return blocks
    .map((block) => {
      if (typeof block === "string") return block;
      const title = block.title ? `**${block.title}**\n\n` : "";
      return title + fence(block.language, block.code);
    })
    .join("\n\n");
}

function packageLabel(pkg) {
  return `${REGISTRIES[pkg.ecosystem]} \`${pkg.coordinate}\` ${pkg.version ?? "(all releases yanked)"}`;
}

function communityRelease({ package: pkg, compatibleOpendal, verifiedVersion }) {
  const release = packageLabel(pkg);
  if (pkg.allYanked) return `${release}. Examples unavailable`;
  const requirement = compatibleOpendal ? `requires ${compatibleOpendal}` : "has an unknown OpenDAL requirement";
  const examples = pkg.examplesUnavailable
    ? `Examples unavailable (verified release ${verifiedVersion} yanked)`
    : `Examples verified with ${verifiedVersion}`;
  return `${release} ${requirement}. ${examples}`;
}

function communityMarkdown(entry, url, category) {
  const { scheme, name, title, kind, language, maintainer, links, package: pkg } = entry;
  const linkLabels = {
    readme: "README",
    registry: "Package",
    docs: "API docs",
    releases: "Releases",
    issues: "Issues",
  };
  const related = Object.entries(linkLabels)
    .filter(([key]) => links[key])
    .map(([key, label]) => `[${label}](${links[key]})`);
  return [
    `# ${scheme ?? name} — ${title}`,
    `> Maintained by ${maintainer} outside the Apache Software Foundation. Community releases are not ASF releases, and the Apache OpenDAL PMC does not maintain, endorse, support, or handle security issues for this project.`,
    scheme && !pkg.examplesUnavailable &&
      "Install this service separately. The `opendal` crate does not include it as a `services-*` feature.",
    entry.summary,
    [
      scheme ? `- Category: ${category}` : `- Kind: ${KINDS[kind].label}`,
      `- Language: ${languages[language].label}`,
      `- Package: ${packageLabel(pkg)}`,
      pkg.examplesUnavailable
        ? "- Installation and quickstart unavailable"
        : `- Installation and quickstart verified with: ${entry.verifiedVersion}`,
      pkg.version && `- OpenDAL requirement for ${pkg.version}: ${entry.compatibleOpendal ?? "Unknown"}`,
      `- Maintainer: ${maintainer}`,
      `- Repository: ${links.repo}`,
      `- Links: [HTML](${url}), ${related.join(", ")}`,
      `- Upstream files: ${links.files.map((f) => `[${f.label}](${f.url})`).join(", ")}`,
    ].filter(Boolean).join("\n"),
    pkg.note,
    "## Installation",
    communityBlocks(entry.installation),
    "## Quickstart",
    communityBlocks(entry.quickstart),
  ]
    .filter(Boolean)
    .join("\n\n");
}

// The full-text collection and the individual downloads share the same Markdown.
function writeCatalogs({ outDir, base, full, services, ecosystem }) {
  for (const dir of ["llms", "services", "layers", "ecosystem"]) {
    fs.mkdirSync(path.join(outDir, dir), { recursive: true });
  }
  function write(file, text) {
    fs.writeFileSync(path.join(outDir, file), `${text}\n`);
  }
  function page(route, content) {
    write(`${route}.md`, content);
    const markdownUrl = `${base}${route}.md`;
    full.push({ link: markdownUrl, content });
    return markdownUrl;
  }

  writeServices(services, base, page, write);
  writeLayers(layersDocs({}).loadContent(), base, page, write);
  writeEcosystem(ecosystem, base, page, write);
}

const communityNotice =
  "Community projects are maintained independently outside the Apache Software Foundation. " +
  "The Apache OpenDAL PMC does not endorse, maintain, support, or handle security issues for them. " +
  "Community releases are not ASF releases.";

function writeServices(services, base, page, write) {
  const { servicesData, capabilitiesData, categories, builtins, community } = services;
  const backends = servicesData.services.map((service) => {
    const { scheme, configs, examples, feature } = service;
    const { category, title } = builtins[scheme];
    const route = `services/${scheme}`;
    const entry = {
      scheme,
      title,
      category,
      source: "builtin",
      feature,
      url: `${base}${route}/`,
      bindings: examples.map((example) => example.binding),
      configs: configs.map(({ name, type, required, default: value, example, deprecated }) => ({
        key: name,
        type,
        required,
        default: value,
        example,
        deprecated,
      })),
    };
    const content = serviceMarkdown(service, entry, categories[category], capabilitiesData, base);
    return { ...entry, markdownUrl: page(route, content) };
  });
  for (const entry of community) {
    const { scheme, title, category, maintainer, language, links } = entry;
    const route = `services/${scheme}`;
    const url = `${base}${route}/`;
    backends.push({
      scheme,
      title,
      category,
      source: "community",
      url,
      bindings: [language],
      package: entry.package,
      verifiedVersion: entry.verifiedVersion,
      compatibleOpendal: entry.compatibleOpendal,
      maintainer,
      repo: links.repo,
      markdownUrl: page(route, communityMarkdown(entry, url, categories[category])),
    });
  }
  write("llms/services.json", JSON.stringify({ categories, services: backends }));
  write("llms/capabilities.json", JSON.stringify(capabilitiesData));
  const serviceIndex = [
    "# OpenDAL services",
    `\n${communityNotice}`,
    `\n[Capability matrix](${base}services/capabilities/) · [JSON](${base}llms/capabilities.json)`,
  ];
  for (const [id, label] of Object.entries(categories)) {
    serviceIndex.push(`\n## ${label}\n`);
    for (const s of backends.filter((s) => s.category === id)) {
      const source =
        s.source === "community"
          ? `Community-maintained by ${s.maintainer}. ${communityRelease(s)}`
          : `Built-in${s.feature ? ` (Cargo feature \`${s.feature}\`)` : ""}. Options: ${s.configs.length}`;
      serviceIndex.push(`- [${s.scheme}](${s.markdownUrl}): ${s.title}. ${source}. HTML: ${s.url}`);
    }
  }
  write("llms-services.txt", serviceIndex.join("\n"));
}

function writeLayers(data, base, page, write) {
  const layers = [];
  const layerIndex = ["# OpenDAL layers"];
  for (const { id, label, slugs } of data.categories) {
    layerIndex.push(`\n## ${label}\n`);
    for (const slug of slugs) {
      const layer = data.layers.find((l) => l.slug === slug);
      const {
        name,
        description,
        note,
        feature,
        registry_name: registryName,
        deprecated,
        examples,
        groups,
        configs,
      } = layersDocs.layerPage(layer, data.bindings);
      const bindings = examples.map((example) => example.binding);
      const route = `layers/${slug}`;
      const url = `${base}${route}/`;
      const cargo = feature ? `\`${feature}\`` : "built-in";
      const sections = [
        `# ${slug} (\`${name}\`)`,
        `Category: ${label} · Cargo feature: ${cargo} · [HTML](${url})`,
        description,
      ];
      if (deprecated) {
        const since = deprecated.since ? ` since ${deprecated.since}` : "";
        sections.push(
          `> **Deprecated${since}:** ${deprecated.note || "This layer is deprecated."}`,
        );
      }
      if (note) sections.push(note);
      sections.push(
        "## Usage",
        "Rust examples assume a configured operator named `op`.",
        examplesMarkdown(examples),
      );
      if (configs.length > 0) {
        sections.push(
          "## Rust configuration reference",
          configuration({ groups, configs }, { registryName }),
        );
      }
      const markdownUrl = page(route, sections.join("\n\n"));
      layers.push({ slug, name, category: id, feature, description, bindings, url, markdownUrl });
      const labels = bindings.map((id) => languages[id].label).join(", ");
      layerIndex.push(
        `- [${slug}](${markdownUrl}): ${description} Languages: ${labels}. Feature: ${cargo}.`,
      );
    }
  }
  write("llms/layers.json", JSON.stringify({ categories: data.categories, layers }));
  write("llms-layers.txt", layerIndex.join("\n"));
}

function writeEcosystem(ecosystem, base, page, write) {
  const projectIndex = [
    "# Community integrations and tools",
    `\n${communityNotice}\n`,
  ];
  const projects = ecosystem.map((entry) => {
    const route = `ecosystem/${entry.slug}`;
    const url = `${base}${route}/`;
    const markdownUrl = page(route, communityMarkdown(entry, url));
    projectIndex.push(
      `- [${entry.name}](${markdownUrl}): ${languages[entry.language].label} ${entry.kind}. ${communityRelease(entry)}. ${entry.summary} [Repository](${entry.links.repo})`,
    );
    return { ...toCard(entry), links: entry.links, url, markdownUrl };
  });
  write("llms/ecosystem.json", JSON.stringify(projects));
  write("llms-ecosystem.txt", projectIndex.join("\n"));
}

module.exports = { communityRelease, writeCatalogs };
