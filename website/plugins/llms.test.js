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
const { load } = require("cheerio");
const { parse } = require("smol-toml");
const config = require("../docusaurus.config");
const { applyGeneratedConfig } = require("../config/site-helpers");
const llms = require("./llms");
const { loadEcosystem } = require("./ecosystem-docs-plugin");

for (const publication of [
  "https://opendal.apache.org/",
  "https://nightlies.apache.org/opendal/opendal-docs-stable/",
  "https://nightlies.apache.org/opendal/opendal-docs-release-v0.60.0/",
  "https://opendal-guide.staged.apache.org/",
]) {
  test(`versioned guides resolve within ${publication}`, (t) =>
    checkGuides(t, new URL(publication)),
  );
}

async function checkGuides(t, publication) {
  const siteDir = path.resolve(__dirname, "..");
  const outDir = fs.mkdtempSync(path.join(os.tmpdir(), "opendal-llms-"));
  t.after(() => fs.rmSync(outDir, { recursive: true, force: true }));
  // Keep the actual canonical URL even when the publication host differs.
  const isStaging = publication.hostname.endsWith(".staged.apache.org");
  const siteConfig = applyGeneratedConfig(
    { ...config, customFields: { isStaging } },
    { baseUrl: publication.pathname },
  );
  fs.writeFileSync(path.join(outDir, "sitemap.xml"), "<urlset/>");
  const plugin = llms(
    { siteDir, outDir, siteConfig },
    {
      llmConfigs: [
        {
          generateLLMsTxt: true,
          sessions: [{ type: "docs", docsDir: "docs", sitemap: "sitemap.xml" }],
        },
      ],
    },
  );
  await plugin.postBuild();

  const read = (file) => fs.readFileSync(path.resolve(siteDir, "..", file), "utf8");
  const pom = load(read("bindings/java/pom.xml"), { xml: true });
  const node = JSON.parse(read("bindings/nodejs/package.json"));
  assert.ok(node.files.includes("LLMS.md"));
  // go.mod records the Go toolchain and dependencies, not this module's version.
  const inventory = read("dev/src/release/package.rs");
  const go = inventory.match(/make_package\(\s*"bindings\/go",\s*"([^"]+)"/)[1];
  const versions = {
    rust: parse(read("rust/Cargo.toml")).workspace.package.version,
    python: parse(read("bindings/python/Cargo.toml")).package.version,
    nodejs: node.version,
    go: `v${go}`,
    java: pom("project > version").text(),
  };

  function links(file, text) {
    const source = new URL(file, publication);
    return Array.from(
      text.matchAll(/\]\(([^)]+)\)|\]: (\S+)/g),
      ([, inline, reference]) => new URL(inline || reference, source).href,
    );
  }

  const index = links("llms.txt", fs.readFileSync(path.join(outDir, "llms.txt"), "utf8"));
  assert.ok(index.includes(`${publication}ecosystem/`), "llms.txt -> ecosystem/");
  const ecosystem = loadEcosystem();
  for (const id of [...Object.keys(versions), "uri"]) {
    const file = `llms-${id}.txt`;
    assert.ok(index.includes(publication + file), file);
    const text = fs.readFileSync(path.join(outDir, file), "utf8");
    assert.match(text, /s3:\/\/my-bucket/);
    assert.doesNotMatch(text, isStaging ? /\]\((?:\.\/|#)/ : /\]\((?:\.\/|\/|#)/);
    if (id === "uri") continue;
    assert.equal(text.split(/\r?\n/, 1)[0].split(" · ")[1], versions[id], file);
    assert.match(text, /^## Stream a large file$/m);
    const route = id === "rust" ? "core" : `bindings/${id}`;
    const destinations = links(file, text);
    const expected = ["llms-uri.txt", `docs/${route}/production/#capability-checks`];
    if (id === "nodejs") {
      expected.push("docs/bindings/nodejs/tasks/#generate-a-presigned-url");
    }
    if (id === "rust") {
      expected.push("docs/specifications/conditional-operations/");
    }
    for (const target of expected) {
      assert.ok(destinations.includes(publication + target), `${file} -> ${target}`);
    }
    // Every community project appears in its language's file, under a heading
    // for its kind, and links to its ecosystem page and upstream repository.
    const community = ecosystem.filter((entry) => entry.language === id);
    assert.equal(/^## Community /m.test(text), community.length > 0, file);
    for (const entry of community) {
      assert.match(text, new RegExp(`^## Community ${entry.kind}s$`, "m"), file);
      assert.ok(
        destinations.includes(`${publication}ecosystem/${entry.slug}/`),
        `${file} -> ecosystem/${entry.slug}/`,
      );
      assert.ok(text.includes(`Repository: ${entry.links.repo}`), `${file} -> ${entry.links.repo}`);
    }
  }
}
