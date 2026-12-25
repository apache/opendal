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
const llms = require("./llms");

test("the index links to guides for the package versions under a nested base URL", async (t) => {
  const siteDir = path.resolve(__dirname, "..");
  const outDir = fs.mkdtempSync(path.join(os.tmpdir(), "opendal-llms-"));
  t.after(() => fs.rmSync(outDir, { recursive: true, force: true }));
  const siteConfig = { url: "https://example.org/", baseUrl: "/stable/" };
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
  const index = fs.readFileSync(path.join(outDir, "llms.txt"), "utf8");
  for (const id of [...Object.keys(versions), "uri"]) {
    const file = `llms-${id}.txt`;
    assert.ok(index.includes(`](https://example.org/stable/${file})`), file);
    const text = fs.readFileSync(path.join(outDir, file), "utf8");
    if (id !== "uri") {
      assert.equal(text.split(/\r?\n/, 1)[0].split(" · ")[1], versions[id], file);
      assert.match(text, /^## Stream a large file$/m);
    }
    assert.match(text, /s3:\/\/my-bucket/);
    assert.doesNotMatch(text, /\]\((?:\.\/|\/|#)/);
  }
});
