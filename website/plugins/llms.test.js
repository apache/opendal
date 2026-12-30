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
const { execFileSync } = require("node:child_process");
const { load } = require("cheerio");
const { parse } = require("smol-toml");
const config = require("../docusaurus.config");
const { applyGeneratedConfig } = require("../config/site-helpers");
const llms = require("./llms");
const { loadEcosystem } = require("./ecosystem-docs-plugin");
const { loadCommunityServices } = require("./services-docs-plugin");
const { services: builtins } = require("../data/services.json");
const { layers } = require("../data/layers");
const capabilities = require("../data/capabilities.json");

test("website release metadata uses stable Git tags", (t) => {
  const repo = fs.mkdtempSync(path.join(os.tmpdir(), "opendal-release-tags-"));
  t.after(() => fs.rmSync(repo, { recursive: true, force: true }));
  const git = (...args) => execFileSync("git", [
    "-c", "user.name=OpenDAL Test", "-c", "user.email=test@example.invalid",
    "-c", "commit.gpgsign=false", "-c", "tag.gpgsign=false",
    "-c", "core.hooksPath=.git/no-hooks",
    "-c", "core.autocrlf=false",
    ...args,
  ], { cwd: repo });

  git("init", "--quiet");
  fs.mkdirSync(path.join(repo, "rust"));
  fs.writeFileSync(path.join(repo, "rust", "Cargo.toml"), "[workspace]\n");
  git("add", "rust/Cargo.toml");
  git("commit", "--quiet", "-m", "Rust workspace");
  git("tag", "v0.60.0");
  git("commit", "--quiet", "--allow-empty", "-m", "Release candidate");
  git("tag", "v0.61.0-rc.1");

  const output = execFileSync(process.execPath, [
    "-e",
    "console.log(JSON.stringify(require(process.argv[1]).getWebsiteSettings()))",
    require.resolve("../config/site-helpers"),
  ], {
    cwd: repo,
    encoding: "utf8",
    env: { ...process.env, OPENDAL_WEBSITE_STAGING: "" },
  });
  const settings = JSON.parse(output);
  assert.equal(settings.websiteVersion, "0.60.0");
  assert.deepEqual(settings.latestRelease, { version: "0.60.0", packageName: "rust" });
});

for (const publication of [
  "https://opendal.apache.org/",
  "https://nightlies.apache.org/opendal/opendal-docs-stable/",
  "https://nightlies.apache.org/opendal/opendal-docs-release-v0.60.0/",
  "https://opendal-guide.staged.apache.org/",
]) {
  test(`guides and catalog artifacts resolve within ${publication}`, (t) =>
    checkGuides(t, new URL(publication)));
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
  const canonical = new URL(siteConfig.baseUrl, siteConfig.url);
  const excluded = [
    "",
    "search",
    "search/",
    "download",
    "download/",
    "services/",
    "layers/",
    "ecosystem/",
    "services/s3/",
    "services/s3/rust/",
    "services/s3/python",
    "services/aistore/",
    "layers/retry/",
    "layers/retry/rust",
    "layers/retry/java/",
    "ecosystem/opendalfs/",
  ];
  const routes = ["docs/core/", "community/", ...excluded];
  for (const route of routes) {
    const dir = path.join(outDir, route);
    fs.mkdirSync(dir, { recursive: true });
    fs.writeFileSync(
      path.join(dir, "index.html"),
      `<title>${route}</title><div class="markdown">Page ${route}</div>`,
    );
  }
  const urls = routes.map((route) => `<url><loc>${canonical}${route}</loc></url>`);
  fs.writeFileSync(path.join(outDir, "sitemap.xml"), `<urlset>${urls.join("")}</urlset>`);
  fs.mkdirSync(path.join(outDir, "blog"));
  fs.writeFileSync(
    path.join(outDir, "blog/rss.xml"),
    `<rss><channel><item><title>Post</title><link>${canonical}blog/post/</link></item></channel></rss>`,
  );
  const [, options] = siteConfig.plugins.find((entry) => entry[0] === require.resolve("./llms"));
  const plugin = llms({ siteDir, outDir, siteConfig }, options);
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

  const output = (file) => fs.readFileSync(path.join(outDir, file), "utf8");
  const text = output("llms.txt");
  const index = links("llms.txt", text);
  const full = output("llms-full.txt");
  const fullUrls = Array.from(
    full.matchAll(/^url: (.+)$/gm),
    ([, url]) => new URL(url, publication).href,
  );
  assert.equal(
    siteConfig.headTags.find((tag) => tag.attributes.title === "LLMs Index").attributes.href,
    publication.pathname + "llms.txt",
  );
  for (const route of ["docs/core/", "community/", "blog/post/"]) {
    assert.ok(index.includes(publication + route), route);
    assert.ok(fullUrls.includes(publication + route), route);
  }
  for (const route of excluded) {
    const count = ["services/", "layers/", "ecosystem/"].includes(route) ? 1 : 0;
    assert.equal(index.filter((url) => url === publication + route).length, count, route);
    assert.ok(!fullUrls.includes(publication + route), route);
  }
  assert.ok(Buffer.byteLength(text) < 15 * 1024);
  assert.ok(index.includes(publication + "llms/capabilities.json"));
  assert.deepEqual(JSON.parse(output("llms/capabilities.json")), capabilities);
  const { services: catalog } = JSON.parse(output("llms/services.json"));
  const { layers: layerCatalog } = JSON.parse(output("llms/layers.json"));
  const projects = JSON.parse(output("llms/ecosystem.json"));
  const ecosystem = loadEcosystem();
  const services = loadCommunityServices();
  for (const [section, entries, sources] of [
    ["services", catalog, [...builtins, ...services]],
    ["layers", layerCatalog, layers],
    ["ecosystem", projects, ecosystem],
  ]) {
    const file = `llms-${section}.txt`;
    assert.ok(index.includes(publication + file));
    assert.ok(index.includes(`${publication}llms/${section}.json`));
    const template = section === "services" ? "{scheme}" : "{slug}";
    const base = isStaging ? publication.pathname : publication.href;
    assert.ok(text.includes(`${base}${section}/${template}.md`));
    const compact = links(file, output(file));
    assert.equal(entries.length, sources.length);
    for (const source of sources) {
      const id = source.scheme ?? source.slug;
      const entry = entries.find((e) => (e.scheme ?? e.slug) === id);
      const route = `${section}/${id}`;
      const md = output(`${route}.md`);
      const url = `${publication}${route}.md`;
      assert.equal(new URL(entry.markdownUrl, publication).href, url);
      assert.equal(new URL(entry.url, publication).href, `${publication}${route}/`);
      assert.equal(compact.filter((link) => link === url).length, 1, route);
      assert.equal(fullUrls.filter((link) => link === url).length, 1, route);
      assert.ok(md.startsWith(`# ${id} `), route);
      assert.ok(links(`${route}.md`, md).includes(`${publication}${route}/`), route);
      assert.ok(full.includes(md.trim()), route);
      assert.match(md, /^```\w+$/m);
      if (source.package) {
        assert.match(md, /outside the Apache Software Foundation.*not ASF releases/);
        assert.match(md, /^## Installation$/m);
        assert.match(md, /^## Quickstart$/m);
        assert.ok(md.includes(source.links.repo));
        assert.deepEqual(entry.package, source.package);
      } else if (source.scheme) {
        assert.equal(entry.configs.length, source.configs.length);
        for (const c of source.configs) {
          const option = entry.configs.find((option) => option.key === c.name);
          for (const key of ["type", "required", "default", "example", "deprecated"]) {
            assert.deepEqual(option[key], c[key], `${route} ${c.name} ${key}`);
          }
          assert.ok(md.includes(`| \`${c.name}\` |`), route);
          if (c.deprecated) assert.ok(md.includes(c.deprecated.note), route);
        }
        assert.deepEqual(
          entry.bindings,
          source.examples.map((e) => e.binding),
        );
        for (const { language, minimal } of source.examples) {
          assert.ok(md.includes(`\`\`\`${language}\n${minimal.trimEnd()}\n\`\`\``), route);
        }
      } else {
        const { slug, description, note, ...snippets } = source;
        assert.deepEqual([...entry.bindings].sort(), Object.keys(snippets).sort());
        for (const code of Object.values(snippets)) assert.ok(md.includes(code.trimEnd()), route);
      }
    }
  }
  const s3 = output("services/s3.md");
  assert.equal(catalog.find((s) => s.scheme === "r2").feature, "services-s3");
  assert.equal(catalog.find((s) => s.scheme === "memory").feature, null);
  assert.match(s3, /write_multi_min_size` 5 MiB/);
  assert.match(s3, /list_with_versions` \(Standard S3 buckets/);
  assert.match(s3, /## Compatible providers[\s\S]*backblazeb2\.com/);
  assert.match(output("llms-ecosystem.txt"), /does not endorse/);
  for (const id of [...Object.keys(versions), "uri"]) {
    const file = `llms-${id}.txt`;
    assert.ok(index.includes(publication + file), file);
    const text = output(file);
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
      assert.ok(!destinations.includes(`${publication}ecosystem/opendal-service-aistore/`));
    }
    for (const target of expected) {
      assert.ok(destinations.includes(publication + target), `${file} -> ${target}`);
    }
    const community = ecosystem.filter((entry) => entry.language === id);
    const backends = services.filter((entry) => entry.language === id);
    assert.equal(/^## Community /m.test(text), community.length + backends.length > 0, file);
    assert.equal(/^## Community services$/m.test(text), backends.length > 0, file);
    for (const entry of backends) {
      assert.ok(destinations.includes(`${publication}services/${entry.scheme}/`), file);
      assert.ok(text.includes(`Repository: ${entry.links.repo}`), file);
    }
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
